package presence_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/crypt"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"github.com/kitze/laravel-go-presence"
)

func newTestEnv(extra map[string]string) *config.Env {
	vars := map[string]string{
		"APP_ENV":              string(config.Testing),
		"APP_DEBUG":            "true",
		"APP_KEY":              crypt.GenerateKey(crypt.AES256CBC),
		"BROADCAST_CONNECTION": "discard",
		"CACHE_STORE":          "memory",
		"FEATURE_STORE":        "memory",
		"MAIL_MAILER":          "log",
		"OTEL_SDK_DISABLED":    "true",
		"QUEUE_CONNECTION":     "sync",
		"SESSION_DRIVER":       "memory",
		"SMS_SENDER":           "log",
		"WORKFLOW_STORE":       "memory",
	}
	for k, v := range extra {
		vars[k] = v
	}
	return config.NewEnv(vars)
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestHeartbeatLeaveAndOrdering(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	hub := presence.New(func(cfg *presence.Config) {
		cfg.Now = clock.Now
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	if st := hub.Heartbeat(presence.Member{ID: ""}); st != presence.StatusOffline {
		t.Fatalf("empty ID status = %q, want offline", st)
	}

	st := hub.Heartbeat(presence.Member{
		ID:             "u2",
		Name:           "zoe",
		Username:       "zoe",
		AvatarImageURL: "https://cdn.example/zoe.png",
		IsMobile:       true,
		Meta:           map[string]any{"roles": []string{"member", "builder"}},
	})
	if st != presence.StatusOnline {
		t.Fatalf("u2 status = %q, want online", st)
	}
	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice", Username: "alice"})
	hub.Heartbeat(presence.Member{ID: "u3", Name: "alice", Username: "alice2"})

	if !hub.IsOnline("u1") || !hub.IsOnline("u2") || hub.IsOnline("unknown") {
		t.Fatalf("unexpected IsOnline checks")
	}
	if got := hub.Count(); got != 3 {
		t.Fatalf("Count = %d, want 3", got)
	}

	members := hub.OnlineMembers()
	if len(members) != 3 {
		t.Fatalf("OnlineMembers len = %d, want 3", len(members))
	}
	// Case-insensitive Name sort, tie-broken by ID.
	if members[0].ID != "u1" || members[1].ID != "u3" || members[2].ID != "u2" {
		t.Fatalf("unexpected order: %+v", members)
	}

	// Re-heartbeat with non-comparable Meta slice must not panic.
	hub.Heartbeat(presence.Member{
		ID:   "u2",
		Name: "zoe",
		Meta: map[string]any{"roles": []string{"member", "builder"}},
	})

	// Explicit StatusOffline acts as Leave.
	if st := hub.Heartbeat(presence.Member{ID: "u3", Status: presence.StatusOffline}); st != presence.StatusOffline {
		t.Fatalf("offline heartbeat status = %q, want offline", st)
	}
	if hub.Count() != 2 || hub.IsOnline("u3") {
		t.Fatalf("u3 should have been removed")
	}

	// Snapshot JSON matches Tinkerer Club keys.
	snap := hub.Snapshot()
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if int(decoded["count"].(float64)) != 2 {
		t.Fatalf("snapshot count = %v, want 2", decoded["count"])
	}
	if _, ok := decoded["members"].([]any); !ok {
		t.Fatalf("missing members array in snapshot JSON: %s", raw)
	}
	if _, ok := decoded["presence"].([]any); !ok {
		t.Fatalf("missing presence array in snapshot JSON: %s", raw)
	}

	hub.Leave("u1")
	if hub.Count() != 1 || hub.IsOnline("u1") {
		t.Fatalf("u1 should be gone after Leave")
	}
}

func TestOnlineAwayOfflineTransitionsAndEviction(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	hub := presence.New(func(cfg *presence.Config) {
		cfg.Now = clock.Now
		cfg.OnlineWindow = 60 * time.Second
		cfg.AwayWindow = 60 * time.Second
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	sub := hub.Subscribe()
	defer sub.Close()

	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
	ev := readEvent(t, sub.Events())
	if ev.Type != presence.EventPresence || ev.Snapshot.Count != 1 || ev.Snapshot.Members[0].Status != presence.StatusOnline {
		t.Fatalf("unexpected join event: %+v", ev)
	}

	// Advance past OnlineWindow into AwayWindow.
	clock.Advance(65 * time.Second)
	if hub.StatusOf("u1") != presence.StatusAway {
		t.Fatalf("status = %q, want away", hub.StatusOf("u1"))
	}
	if hub.IsOnline("u1") || !hub.IsActive("u1") {
		t.Fatalf("expected !IsOnline && IsActive during away window")
	}
	if hub.Count() != 0 || hub.VisibleCount() != 1 {
		t.Fatalf("Count=%d VisibleCount=%d, want 0 and 1", hub.Count(), hub.VisibleCount())
	}

	evictedM, _ := hub.EvictNow()
	if evictedM != 0 {
		t.Fatalf("evictedM = %d, want 0 during away window", evictedM)
	}
	ev = readEvent(t, sub.Events())
	if ev.Snapshot.Members[0].Status != presence.StatusAway {
		t.Fatalf("expected away transition broadcast, got %+v", ev.Snapshot.Members[0])
	}

	// Advance past VisibleWindow (Online + Away).
	clock.Advance(60 * time.Second)
	evictedM, _ = hub.EvictNow()
	if evictedM != 1 {
		t.Fatalf("evictedM = %d, want 1", evictedM)
	}
	ev = readEvent(t, sub.Events())
	if ev.Snapshot.Count != 0 || len(ev.Snapshot.Members) != 0 {
		t.Fatalf("expected empty snapshot after eviction, got %+v", ev.Snapshot)
	}
}

func TestBackgroundTTLEvictionAndTypingIndicators(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.OnlineWindow = 50 * time.Millisecond
		cfg.AwayWindow = 0
		cfg.TypingTTL = 50 * time.Millisecond
		cfg.EvictInterval = 15 * time.Millisecond
	})
	defer hub.Close()

	sub := hub.Subscribe(presence.WithChannel("dm-42"))
	defer sub.Close()

	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
	hub.SetTyping("dm-42", "u1", "Alice", 0)
	hub.SetTyping("dm-other", "u2", "Bob", 0)

	if typing := hub.TypingIn("dm-42"); len(typing) != 1 || typing[0].UserName != "Alice" {
		t.Fatalf("TypingIn(dm-42) = %+v", typing)
	}

	// Subscriber watching dm-42 receives presence + dm-42 typing, NOT dm-other typing.
	seenTyping := false
	deadline := time.After(500 * time.Millisecond)
	for !seenTyping {
		select {
		case ev := <-sub.Events():
			if ev.Type == presence.EventTyping {
				if ev.ChannelID != "dm-42" {
					t.Fatalf("unexpected channel event %q", ev.ChannelID)
				}
				seenTyping = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for typing event")
		}
	}

	// Wait for automatic background eviction to emit BOTH an empty presence
	// snapshot and an empty typing update for dm-42.
	var sawEvictedPresence, sawEvictedTyping bool
	evictDeadline := time.After(600 * time.Millisecond)
	for !sawEvictedPresence || !sawEvictedTyping {
		select {
		case ev := <-sub.Events():
			if ev.Type == presence.EventPresence && ev.Snapshot != nil && ev.Snapshot.Count == 0 {
				sawEvictedPresence = true
			}
			if ev.Type == presence.EventTyping && ev.ChannelID == "dm-42" && ev.Typing != nil && len(ev.Typing.Typing) == 0 {
				sawEvictedTyping = true
			}
		case <-evictDeadline:
			t.Fatalf("timed out waiting for background eviction events (presence=%v typing=%v)", sawEvictedPresence, sawEvictedTyping)
		}
	}
	if evM, evT := hub.EvictNow(); evM != 0 || evT != 0 {
		t.Fatalf("expected background eviction to have already pruned records, EvictNow()=(%d, %d)", evM, evT)
	}

	// ClearTyping works immediately.
	hub.SetTyping("dm-42", "u1", "Alice", 5*time.Second)
	if len(hub.TypingIn("dm-42")) != 1 {
		t.Fatalf("expected active typing entry")
	}
	hub.ClearTyping("dm-42", "u1")
	if len(hub.TypingIn("dm-42")) != 0 {
		t.Fatalf("expected typing cleared")
	}

	// Leave also clears typing and channel presence.
	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
	hub.HeartbeatChannel("event-1", presence.Member{ID: "u1", Name: "Alice"})
	hub.SetTyping("dm-42", "u1", "Alice", 5*time.Second)
	hub.Leave("u1")
	if len(hub.TypingIn("dm-42")) != 0 || len(hub.ChannelMembers("event-1")) != 0 {
		t.Fatalf("Leave should clear typing and channel presence")
	}
}

func TestChannelOnlyAndExcludeFilter(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	sub := hub.Subscribe(
		presence.WithChannelOnly("room-1"),
		presence.WithExcludeUsers("blocked-u"),
	)
	defer sub.Close()

	// Global heartbeat should NOT reach a channel-only subscriber.
	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})

	// Channel presence & typing for room-1 DO reach it, with blocked-u filtered out.
	hub.HeartbeatChannel("room-1", presence.Member{ID: "blocked-u", Name: "Blocked"})
	hub.HeartbeatChannel("room-1", presence.Member{ID: "u1", Name: "Alice"})
	hub.SetTyping("room-1", "blocked-u", "Blocked", 5*time.Second)
	hub.SetTyping("room-1", "u1", "Alice", 5*time.Second)

	// Drain events and assert none are global EventPresence and blocked-u is never exposed.
	var sawChannelPresence, sawTyping bool
	for i := 0; i < 4; i++ {
		ev := readEvent(t, sub.Events())
		if ev.Type == presence.EventPresence {
			t.Fatalf("channel-only subscriber received global presence event")
		}
		if ev.Type == presence.EventChannelPresence {
			sawChannelPresence = true
			for _, m := range ev.ChannelSnapshot.Members {
				if m.ID == "blocked-u" {
					t.Fatalf("blocked user leaked in channel snapshot")
				}
			}
		}
		if ev.Type == presence.EventTyping {
			sawTyping = true
			for _, te := range ev.Typing.Typing {
				if te.UserID == "blocked-u" {
					t.Fatalf("blocked user leaked in typing update")
				}
			}
		}
	}
	if !sawChannelPresence || !sawTyping {
		t.Fatalf("expected both channel presence and typing events")
	}
}

func TestServeSSEStreamingKeepAliveAndDisconnect(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.KeepAlive = 35 * time.Millisecond
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice", Username: "alice"})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.ServeSSE(w, r, presence.WithChannel("dm-1"))
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	lines := make(chan string, 64)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()

	// 1. Expect initial presence event with Alice.
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"Alice"`)
	}, "initial presence snapshot")

	// 2. Trigger typing event and verify live fanout.
	hub.SetTyping("dm-1", "u1", "Alice", 5*time.Second)
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"dm-1"`)
	}, "live typing event")

	// 3. Wait for keepalive comment during quiet period.
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, ":")
	}, "SSE keepalive comment")

	// 4. Cancel client request and ensure stream terminates cleanly.
	cancel()
	drainClosed(t, lines, 500*time.Millisecond)
}

func TestServeSSERawMessageEventAndHubClose(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
	})

	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.ServeSSE(w, r, presence.WithRawMessageEvent())
	}))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	lines := make(chan string, 32)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()

	// First non-empty line should be "data: ..." without an "event:" prefix.
	var firstLine string
	select {
	case firstLine = <-lines:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out reading first SSE line")
	}
	if !strings.HasPrefix(firstLine, "data: ") {
		t.Fatalf("expected raw data line, got %q", firstLine)
	}

	// Closing the hub must cleanly terminate the open SSE handler.
	if err := hub.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	drainClosed(t, lines, 500*time.Millisecond)
}

func TestLaravelPackageIntegrationAndStreamHandler(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.KeepAlive = 50 * time.Millisecond
		cfg.RoutePrefix = "/presence"
	})
	defer hub.Close()

	env := newTestEnv(map[string]string{
		"PRESENCE_ONLINE_WINDOW": "45s",
		"PRESENCE_TYPING_TTL":    "5s",
	})
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{hub},
		Routes: laravel.Routes{
			API: func(route *routing.Router, _ *config.Config) {
				route.Get("/presence-check", func(r *web.Request) *web.Response {
					h := presence.From(r)
					h.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
					return web.JSON(map[string]any{
						"count":  h.Count(),
						"online": h.IsOnline("u1"),
					})
				})
			},
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	if got := hub.Config().OnlineWindow; got != 45*time.Second {
		t.Fatalf("OnlineWindow from env = %v, want 45s", got)
	}
	if got := hub.Config().TypingTTL; got != 5*time.Second {
		t.Fatalf("TypingTTL from env = %v, want 5s", got)
	}
	if presence.From(app.Context(context.Background())) != hub {
		t.Fatalf("presence.From(app.Context) did not return registered hub")
	}

	srv := httptest.NewServer(app)
	defer srv.Close()

	checkResp, err := srv.Client().Get(srv.URL + "/api/presence-check")
	if err != nil {
		t.Fatalf("GET /api/presence-check: %v", err)
	}
	defer checkResp.Body.Close()
	if checkResp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", checkResp.StatusCode)
	}
	var payload struct {
		Count  int  `json:"count"`
		Online bool `json:"online"`
	}
	if err := json.NewDecoder(checkResp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode check response: %v", err)
	}
	if payload.Count != 1 || !payload.Online {
		t.Fatalf("unexpected check payload: %+v", payload)
	}

	// Exercise the Laravel Stream(*web.Request) *web.Response handler via the
	// mounted /api/presence/stream route.
	hub.SetTyping("dm-9", "u1", "Alice", 5*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/presence/stream?channel=dm-9", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q", ct)
	}

	lines := make(chan string, 64)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()

	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"Alice"`)
	}, "Laravel SSE initial presence")
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"dm-9"`)
	}, "Laravel SSE initial typing")

	cancel()
	drainClosed(t, lines, 500*time.Millisecond)
}

func TestLaravelStartupValidation(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.OnlineWindow = -1 * time.Second
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	env := newTestEnv(nil)
	_, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{hub},
	})
	if err == nil || !strings.Contains(err.Error(), "OnlineWindow") {
		t.Fatalf("got %v, want OnlineWindow validation error", err)
	}
}

func TestConcurrentRaceAndNoGoroutineLeaks(t *testing.T) {
	// Not parallel so goroutine baseline check is clean.
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.OnlineWindow = 200 * time.Millisecond
		cfg.AwayWindow = 100 * time.Millisecond
		cfg.TypingTTL = 100 * time.Millisecond
		cfg.EvictInterval = 10 * time.Millisecond
	})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			uid := fmt.Sprintf("user-%d", id)
			ch := fmt.Sprintf("chan-%d", id%3)
			sub := hub.Subscribe(presence.WithChannel(ch))
			defer sub.Close()

			for i := 0; i < 40; i++ {
				hub.Heartbeat(presence.Member{ID: uid, Name: uid, IsMobile: i%2 == 0})
				hub.HeartbeatChannel(ch, presence.Member{ID: uid, Name: uid})
				hub.SetTyping(ch, uid, uid, 50*time.Millisecond)
				_ = hub.OnlineMembers()
				_ = hub.VisibleMembers()
				_ = hub.Count()
				_ = hub.Snapshot()
				_ = hub.TypingIn(ch)
				if i%10 == 0 {
					hub.ClearTyping(ch, uid)
				}
			}
			hub.Leave(uid)
		}(g)
	}
	wg.Wait()

	if err := hub.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent second Close.
	if err := hub.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	waitUntil(t, 500*time.Millisecond, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+2
	}, fmt.Sprintf("goroutines to return near baseline %d (current %d)", baseline, runtime.NumGoroutine()))
}

func readEvent(t *testing.T, ch <-chan presence.Event) presence.Event {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("event channel closed unexpectedly")
		}
		return ev
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for event")
		return presence.Event{}
	}
}

func waitForLine(t *testing.T, lines <-chan string, match func(string) bool, desc string) {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatalf("stream closed before receiving %s", desc)
			}
			if match(line) {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %s", desc)
		}
	}
}

func drainClosed(t *testing.T, ch <-chan string, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for stream to close")
		}
	}
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestGlobalSubscriberDoesNotReceivePrivateChannels(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	globalSub := hub.Subscribe()
	defer globalSub.Close()
	emptyAllowlistSub := hub.Subscribe(presence.WithChannels())
	defer emptyAllowlistSub.Close()

	hub.HeartbeatChannel("private-room-1", presence.Member{ID: "u1", Name: "Alice"})
	hub.SetTyping("private-dm-1", "u1", "Alice", 5*time.Second)
	hub.Heartbeat(presence.Member{ID: "u2", Name: "Bob"})

	for name, sub := range map[string]*presence.Subscription{
		"global":         globalSub,
		"emptyAllowlist": emptyAllowlistSub,
	} {
		ev := readEvent(t, sub.Events())
		if ev.Type != presence.EventPresence {
			t.Fatalf("%s subscriber leaked private channel event: %+v", name, ev)
		}
		select {
		case extra := <-sub.Events():
			t.Fatalf("%s subscriber unexpectedly received extra event: %+v", name, extra)
		default:
		}
	}
}

func TestStreamChannelAuthorizerAndQueryLimits(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.RoutePrefix = "/presence"
		cfg.AuthorizeChannel = func(_ *web.Request, channelID string) bool {
			return channelID == "public-room"
		}
	})
	defer hub.Close()

	env := newTestEnv(nil)
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{hub},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	// Unauthorized private channel must be rejected with 403.
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/presence/stream?channel=private-dm", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unauthorized channel status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// Excessively many channels must be rejected with 400.
	var qs strings.Builder
	for i := 0; i < 70; i++ {
		if i > 0 {
			qs.WriteByte('&')
		}
		fmt.Fprintf(&qs, "channel=c%d", i)
	}
	recTooMany := httptest.NewRecorder()
	app.ServeHTTP(recTooMany, httptest.NewRequest(http.MethodGet, "/api/presence/stream?"+qs.String(), nil))
	if recTooMany.Code != http.StatusBadRequest {
		t.Fatalf("too many channels status = %d, want 400", recTooMany.Code)
	}
}

func TestMemberFilterReentrantHubCallsNoDeadlock(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	filter := presence.WithMemberFilter(func(m presence.Member) bool {
		return hub.IsOnline(m.ID)
	})
	sub := hub.Subscribe(filter)
	defer sub.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
		_ = hub.Snapshot(filter)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("deadlocked calling hub.IsOnline inside WithMemberFilter")
	}
	ev := readEvent(t, sub.Events())
	if ev.Snapshot == nil || ev.Snapshot.Count != 1 {
		t.Fatalf("unexpected snapshot: %+v", ev)
	}
}

func TestDeepCloneMetaAndSubscriberSliceIsolation(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	subA := hub.Subscribe(presence.WithChannel("room-1"))
	defer subA.Close()
	subB := hub.Subscribe(presence.WithChannel("room-1"))
	defer subB.Close()

	roles := []string{"member"}
	nested := map[string]any{"badge": "gold"}
	hub.Heartbeat(presence.Member{
		ID:   "u1",
		Name: "Alice",
		Meta: map[string]any{"roles": roles, "nested": nested},
	})
	// Mutating caller's nested slice and map must not affect hub state.
	roles[0] = "mutated"
	nested["badge"] = "corrupted"

	evA := readEvent(t, subA.Events())
	evB := readEvent(t, subB.Events())

	// Mutating subscriber A's payload must not affect subscriber B or hub state.
	evA.Snapshot.Members[0].Name = "Hacked"
	evA.Snapshot.Members[0].Meta["roles"].([]string)[0] = "hacked"
	evA.Snapshot.Presence[0].ID = "hacked"

	if evB.Snapshot.Members[0].Name != "Alice" {
		t.Fatalf("subscriber B observed subscriber A mutation: %+v", evB.Snapshot.Members[0])
	}
	if got := evB.Snapshot.Members[0].Meta["roles"].([]string)[0]; got != "member" {
		t.Fatalf("subscriber B meta roles = %q, want member", got)
	}
	if got := evB.Snapshot.Members[0].Meta["nested"].(map[string]any)["badge"]; got != "gold" {
		t.Fatalf("subscriber B meta nested = %v, want gold", got)
	}
	if evB.Snapshot.Presence[0].ID != "u1" {
		t.Fatalf("subscriber B presence slice aliased with A: %+v", evB.Snapshot.Presence[0])
	}

	// Typing slice isolation across unfiltered subscribers.
	hub.SetTyping("room-1", "u1", "Alice", 5*time.Second)
	tA := readEvent(t, subA.Events())
	tB := readEvent(t, subB.Events())
	tA.Typing.Typing[0].UserName = "Hacked"
	if tB.Typing.Typing[0].UserName != "Alice" {
		t.Fatalf("typing slice aliased across subscribers: %+v", tB.Typing.Typing[0])
	}
}

func TestSlowConsumerCoalescesByTopic(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.SubscriberBuffer = 4
	})
	defer hub.Close()

	sub := hub.Subscribe(presence.WithChannel("room-1"))
	defer sub.Close()

	// Room member joins then leaves -> final empty room-1 snapshot enters buffer.
	hub.HeartbeatChannel("room-1", presence.Member{ID: "u1", Name: "Alice"})
	hub.LeaveChannel("room-1", "u1")

	// Burst of 20 unrelated global presence updates overflows the 4-slot buffer.
	for i := 0; i < 20; i++ {
		hub.Heartbeat(presence.Member{ID: fmt.Sprintf("g-%d", i), Name: fmt.Sprintf("User %d", i)})
	}

	var sawEmptyRoom1, sawLatestGlobal bool
	deadline := time.After(500 * time.Millisecond)
	for !sawEmptyRoom1 || !sawLatestGlobal {
		select {
		case ev := <-sub.Events():
			if ev.Type == presence.EventChannelPresence && ev.ChannelID == "room-1" && ev.ChannelSnapshot.Count == 0 {
				sawEmptyRoom1 = true
			}
			if ev.Type == presence.EventPresence && ev.Snapshot.Count == 20 {
				sawLatestGlobal = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for coalesced final states (sawEmptyRoom1=%v sawLatestGlobal=%v)", sawEmptyRoom1, sawLatestGlobal)
		}
	}
}

func TestZeroValueHubAndNegativeBufferSafe(t *testing.T) {
	t.Parallel()

	var zeroHub presence.Hub
	env := newTestEnv(map[string]string{
		"PRESENCE_EVICT_INTERVAL": "-1s",
	})
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{&zeroHub},
	})
	if err != nil {
		t.Fatalf("laravel.New with zero-value Hub: %v", err)
	}
	defer app.Close()
	defer zeroHub.Close()

	if st := zeroHub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"}); st != presence.StatusOnline {
		t.Fatalf("zeroHub Heartbeat status = %q, want online", st)
	}
	sub := zeroHub.Subscribe()
	sub.Close()

	negBufHub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.SubscriberBuffer = -5
	})
	defer negBufHub.Close()
	sub2 := negBufHub.Subscribe()
	sub2.Close()
}

type deadlineTrackingWriter struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (d *deadlineTrackingWriter) SetWriteDeadline(t time.Time) error {
	d.deadlines = append(d.deadlines, t)
	return nil
}

func TestServeSSESetsAndClearsWriteDeadlines(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.WriteTimeout = 2 * time.Second
	})
	defer hub.Close()
	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/stream", nil).WithContext(ctx)
	w := &deadlineTrackingWriter{ResponseRecorder: httptest.NewRecorder()}

	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.ServeSSE(w, req)
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()
	<-done

	var nonZero, zero int
	for _, dl := range w.deadlines {
		if dl.IsZero() {
			zero++
		} else {
			nonZero++
		}
	}
	if nonZero < 2 || zero < 2 {
		t.Fatalf("expected ServeSSE to set and clear write deadlines, got nonZero=%d zero=%d", nonZero, zero)
	}
}
