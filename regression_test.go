package presence_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kitze/laravel-go-presence"
)

func TestMemberFilterReentrantMutationsNoDeadlock(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	hub.SetTyping("dm-1", "u1", "Alice", 5*time.Second)

	var triggered atomic.Bool
	sub := hub.Subscribe(
		presence.WithChannel("dm-1"),
		presence.WithMemberFilter(func(m presence.Member) bool {
			if m.ID == "u1" && triggered.CompareAndSwap(false, true) {
				hub.ClearTyping("dm-1", "u1")
			}
			return true
		}),
	)
	defer sub.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
		hub.Heartbeat(presence.Member{ID: "u2", Name: "Bob"})
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("deadlocked calling ClearTyping inside WithMemberFilter")
	}

	if got := hub.TypingIn("dm-1"); len(got) != 0 {
		t.Fatalf("expected typing cleared by reentrant filter call, got %+v", got)
	}
	if hub.Count() != 2 {
		t.Fatalf("expected Count=2 after subsequent heartbeat, got %d", hub.Count())
	}
}

func TestHeartbeatDetectsAwayToOnlineAndExpiredToOnlineWithoutEvict(t *testing.T) {
	t.Parallel()

	t.Run("global", func(t *testing.T) {
		clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
		hub := presence.New(func(cfg *presence.Config) {
			cfg.Now = clock.Now
			cfg.OnlineWindow = 30 * time.Second
			cfg.AwayWindow = 30 * time.Second
			cfg.EvictInterval = -1
		})
		defer hub.Close()

		sub := hub.Subscribe()
		defer sub.Close()

		hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
		_ = readEvent(t, sub.Events())

		// Advance past OnlineWindow into AwayWindow WITHOUT calling EvictNow.
		clock.Advance(40 * time.Second)
		if snap := hub.Snapshot(); snap.Members[0].Status != presence.StatusAway {
			t.Fatalf("expected away in snapshot, got %q", snap.Members[0].Status)
		}

		// Fresh identical heartbeat must emit away -> online broadcast.
		hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
		ev := readEvent(t, sub.Events())
		if ev.Type != presence.EventPresence || ev.Snapshot.Members[0].Status != presence.StatusOnline {
			t.Fatalf("expected away->online global event, got %+v", ev)
		}

		// Advance past VisibleWindow (expired/offline) WITHOUT calling EvictNow.
		clock.Advance(90 * time.Second)
		hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})
		ev2 := readEvent(t, sub.Events())
		if ev2.Type != presence.EventPresence || ev2.Snapshot.Count != 1 || ev2.Snapshot.Members[0].Status != presence.StatusOnline {
			t.Fatalf("expected expired->online global event, got %+v", ev2)
		}
	})

	t.Run("channel", func(t *testing.T) {
		clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
		hub := presence.New(func(cfg *presence.Config) {
			cfg.Now = clock.Now
			cfg.OnlineWindow = 30 * time.Second
			cfg.AwayWindow = 30 * time.Second
			cfg.EvictInterval = -1
		})
		defer hub.Close()

		sub := hub.Subscribe(presence.WithChannelOnly("room-1"))
		defer sub.Close()

		hub.HeartbeatChannel("room-1", presence.Member{ID: "u1", Name: "Alice"})
		_ = readEvent(t, sub.Events())

		// Advance past OnlineWindow into AwayWindow WITHOUT calling EvictNow.
		clock.Advance(40 * time.Second)
		if cm := hub.ChannelMembers("room-1"); len(cm) != 1 || cm[0].Status != presence.StatusAway {
			t.Fatalf("expected away in channel members, got %+v", cm)
		}

		// Fresh identical channel heartbeat must emit away -> online broadcast.
		hub.HeartbeatChannel("room-1", presence.Member{ID: "u1", Name: "Alice"})
		chEv := readEvent(t, sub.Events())
		if chEv.Type != presence.EventChannelPresence || chEv.ChannelSnapshot.Members[0].Status != presence.StatusOnline {
			t.Fatalf("expected away->online channel event, got %+v", chEv)
		}

		// Advance past VisibleWindow (expired/offline) WITHOUT calling EvictNow.
		clock.Advance(90 * time.Second)
		hub.HeartbeatChannel("room-1", presence.Member{ID: "u1", Name: "Alice"})
		chEv2 := readEvent(t, sub.Events())
		if chEv2.Type != presence.EventChannelPresence || chEv2.ChannelSnapshot.Count != 1 || chEv2.ChannelSnapshot.Members[0].Status != presence.StatusOnline {
			t.Fatalf("expected expired->online channel event, got %+v", chEv2)
		}
	})
}

func TestOverflowCoalescingMonotonicOrderAndRetainsAllTopics(t *testing.T) {
	t.Parallel()

	// 1. Concurrent consumer + overflow producer: revisions per topic must NEVER decrease.
	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.SubscriberBuffer = 2
	})
	defer hub.Close()

	sub := hub.Subscribe(presence.WithChannel("room-1"))
	defer sub.Close()

	const total = 200
	var wg sync.WaitGroup
	wg.Add(1)
	var maxGlobalSeen int
	go func() {
		defer wg.Done()
		for ev := range sub.Events() {
			if ev.Type == presence.EventPresence && ev.Snapshot != nil && len(ev.Snapshot.Members) == 1 {
				rev, ok := ev.Snapshot.Members[0].Meta["rev"].(int)
				if !ok {
					continue
				}
				if rev < maxGlobalSeen {
					t.Errorf("non-monotonic global revision: saw %d after %d", rev, maxGlobalSeen)
				}
				maxGlobalSeen = rev
				if rev == total {
					return
				}
			}
		}
	}()

	for i := 1; i <= total; i++ {
		hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice", Meta: map[string]any{"rev": i}})
		if i%3 == 0 {
			hub.SetTyping("room-1", "u1", "Alice", 5*time.Second)
		}
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for final revision %d (last seen=%d)", total, maxGlobalSeen)
	}

	// 2. Distinct topics exceeding SubscriberBuffer: EVERY topic's final state must be delivered.
	hub2 := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.SubscriberBuffer = 2
	})
	defer hub2.Close()

	const numChannels = 10
	channels := make([]string, numChannels)
	for i := range numChannels {
		channels[i] = fmt.Sprintf("ch-%02d", i)
	}
	sub2 := hub2.Subscribe(presence.WithChannels(channels...))
	defer sub2.Close()

	// Emit join then leave + typing set then clear on all 10 channels + global burst = 21 distinct topics > buffer 2!
	for _, ch := range channels {
		hub2.HeartbeatChannel(ch, presence.Member{ID: "u1", Name: "Alice"})
		hub2.LeaveChannel(ch, "u1")
		hub2.SetTyping(ch, "u1", "Alice", 5*time.Second)
		hub2.ClearTyping(ch, "u1")
	}
	for i := 1; i <= 15; i++ {
		hub2.Heartbeat(presence.Member{ID: fmt.Sprintf("g-%d", i), Name: fmt.Sprintf("G%d", i)})
	}

	gotChEmpty := make(map[string]bool)
	gotTypingEmpty := make(map[string]bool)
	gotGlobal15 := false
	deadline := time.After(2 * time.Second)
	for len(gotChEmpty) < numChannels || len(gotTypingEmpty) < numChannels || !gotGlobal15 {
		select {
		case ev := <-sub2.Events():
			switch ev.Type {
			case presence.EventChannelPresence:
				if ev.ChannelSnapshot != nil && ev.ChannelSnapshot.Count == 0 {
					gotChEmpty[ev.ChannelID] = true
				}
			case presence.EventTyping:
				if ev.Typing != nil && len(ev.Typing.Typing) == 0 {
					gotTypingEmpty[ev.ChannelID] = true
				}
			case presence.EventPresence:
				if ev.Snapshot != nil && ev.Snapshot.Count == 15 {
					gotGlobal15 = true
				}
			}
		case <-deadline:
			t.Fatalf("missing final topic states: chEmpty=%d/%d typingEmpty=%d/%d global15=%v",
				len(gotChEmpty), numChannels, len(gotTypingEmpty), numChannels, gotGlobal15)
		}
	}
}

func TestInitialSSESnapshotsIncludeEmptyChannelsAndFilteredRosters(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	hub := presence.New(func(cfg *presence.Config) {
		cfg.Now = clock.Now
		cfg.EvictInterval = -1
		cfg.TypingTTL = 5 * time.Second
	})
	defer hub.Close()

	// room-filtered has only blocked user; room-expired had typing that expired; room-empty has nothing.
	hub.HeartbeatChannel("room-filtered", presence.Member{ID: "blocked", Name: "Blocked"})
	hub.SetTyping("room-expired", "u1", "Alice", 5*time.Second)
	clock.Advance(10 * time.Second)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.ServeSSE(w, r,
			presence.WithChannels("room-empty", "room-expired", "room-filtered"),
			presence.WithExcludeUsers("blocked"),
		)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	defer resp.Body.Close()

	type sseFrame struct {
		event string
		data  string
	}
	frames := make(chan sseFrame, 16)
	go func() {
		defer close(frames)
		sc := bufio.NewScanner(resp.Body)
		var cur sseFrame
		for sc.Scan() {
			line := sc.Text()
			if line == "" {
				if cur.data != "" {
					frames <- cur
					cur = sseFrame{}
				}
				continue
			}
			if strings.HasPrefix(line, "event: ") {
				cur.event = strings.TrimPrefix(line, "event: ")
			} else if strings.HasPrefix(line, "data: ") {
				cur.data = strings.TrimPrefix(line, "data: ")
			}
		}
	}()

	// Expect 1 global presence + 3 empty channel_presence + 3 empty typing = 7 initial frames!
	gotCh := make(map[string]presence.ChannelSnapshot)
	gotTyping := make(map[string]presence.TypingUpdate)
	deadline := time.After(time.Second)
	for len(gotCh) < 3 || len(gotTyping) < 3 {
		select {
		case f := <-frames:
			switch f.event {
			case string(presence.EventChannelPresence):
				var cs presence.ChannelSnapshot
				if err := json.Unmarshal([]byte(f.data), &cs); err != nil {
					t.Fatalf("unmarshal channel_presence: %v", err)
				}
				if cs.Members == nil || len(cs.Members) != 0 || cs.Count != 0 {
					t.Fatalf("expected non-nil empty members for %s, got %s", cs.ChannelID, f.data)
				}
				gotCh[cs.ChannelID] = cs
			case string(presence.EventTyping):
				var tu presence.TypingUpdate
				if err := json.Unmarshal([]byte(f.data), &tu); err != nil {
					t.Fatalf("unmarshal typing: %v", err)
				}
				if tu.Typing == nil || len(tu.Typing) != 0 {
					t.Fatalf("expected non-nil empty typing for %s, got %s", tu.ChannelID, f.data)
				}
				gotTyping[tu.ChannelID] = tu
			}
		case <-deadline:
			t.Fatalf("timed out waiting for empty initial frames: gotCh=%v gotTyping=%v", gotCh, gotTyping)
		}
	}
	cancel()
}

func TestMetadataCloningOverlappingSlicesStructsPointersArraysAndFilterIsolation(t *testing.T) {
	t.Parallel()

	type namedTags []string
	type profile struct {
		Tags []string
		Note *string
	}

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
	})
	defer hub.Close()

	values := []any{"a", "b", "c"}
	note := "initial"
	prof := profile{Tags: []string{"original"}, Note: &note}
	arr := [2]map[string]any{{"k": "v1"}, {"k": "v2"}}
	nt := namedTags{"go", "sse"}

	if _, err := hub.HeartbeatChecked(presence.Member{
		ID:   "u1",
		Name: "Alice",
		Meta: map[string]any{
			"views":   []any{values[:1], values[:3]},
			"profile": prof,
			"ptr":     &prof,
			"arr":     arr,
			"named":   nt,
		},
	}); err != nil {
		t.Fatalf("HeartbeatChecked: %v", err)
	}

	// Mutate caller's originals after Heartbeat.
	values[0] = "MUTATED"
	prof.Tags[0] = "MUTATED"
	note = "MUTATED"
	arr[0]["k"] = "MUTATED"
	nt[0] = "MUTATED"

	snap := hub.Snapshot()
	meta := snap.Members[0].Meta
	views := meta["views"].([]any)
	if len(views[0].([]any)) != 1 || len(views[1].([]any)) != 3 {
		t.Fatalf("overlapping slice views corrupted: len0=%d len1=%d", len(views[0].([]any)), len(views[1].([]any)))
	}
	if views[1].([]any)[0] != "a" || views[1].([]any)[2] != "c" {
		t.Fatalf("slice contents mutated: %+v", views[1])
	}
	gotProf := meta["profile"].(profile)
	if gotProf.Tags[0] != "original" || *gotProf.Note != "initial" {
		t.Fatalf("struct/pointer mutation leaked: %+v (%q)", gotProf, *gotProf.Note)
	}
	gotPtr := meta["ptr"].(*profile)
	if gotPtr.Tags[0] != "original" || *gotPtr.Note != "initial" {
		t.Fatalf("pointer-to-struct mutation leaked: %+v", gotPtr)
	}
	gotArr := meta["arr"].([2]map[string]any)
	if gotArr[0]["k"] != "v1" {
		t.Fatalf("array-of-map mutation leaked: %+v", gotArr)
	}
	gotNamed := meta["named"].(namedTags)
	if gotNamed[0] != "go" {
		t.Fatalf("named slice mutation leaked: %+v", gotNamed)
	}

	// Filter mutation isolation between two subscribers.
	subMutator := hub.Subscribe(presence.WithMemberFilter(func(m presence.Member) bool {
		if m.Meta != nil {
			m.Meta["injected"] = "evil"
			if nt2, ok := m.Meta["named"].(namedTags); ok && len(nt2) > 0 {
				nt2[0] = "filter-corrupted"
			}
		}
		return true
	}))
	defer subMutator.Close()

	subClean := hub.Subscribe(presence.WithMemberFilter(func(m presence.Member) bool {
		return true
	}))
	defer subClean.Close()

	hub.Heartbeat(presence.Member{
		ID:   "u2",
		Name: "Bob",
		Meta: map[string]any{"named": namedTags{"clean"}},
	})
	evMut := readEvent(t, subMutator.Events())
	evClean := readEvent(t, subClean.Events())

	for label, ev := range map[string]presence.Event{"mutator": evMut, "clean": evClean} {
		for _, m := range ev.Snapshot.Members {
			if m.ID == "u2" {
				if _, leaked := m.Meta["injected"]; leaked {
					t.Fatalf("[%s] filter mutation leaked injected key: %+v", label, m.Meta)
				}
				if got := m.Meta["named"].(namedTags)[0]; got != "clean" {
					t.Fatalf("[%s] filter mutation corrupted named slice: %q", label, got)
				}
			}
		}
	}
}

func TestNonSerializableMetadataRejectedAndStreamContinues(t *testing.T) {
	t.Parallel()

	var sseErrors atomic.Int32
	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.OnSSEError = func(_ error) {
			sseErrors.Add(1)
		}
	})
	defer hub.Close()

	hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.ServeSSE(w, r)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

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
	}, "initial Alice")

	// Reject NaN, unsupported map key type, and cyclic metadata.
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	badMetas := []map[string]any{
		{"bad": math.NaN()},
		{"bad": map[struct{ A int }]string{{A: 1}: "x"}},
		{"bad": func() {}},
		cyclic,
	}
	for i, bad := range badMetas {
		if _, err := hub.HeartbeatChecked(presence.Member{ID: "u1", Name: "Corrupted", Meta: bad}); err == nil {
			t.Fatalf("badMetas[%d]: expected HeartbeatChecked error", i)
		}
		if _, err := hub.HeartbeatChannelChecked("room-1", presence.Member{ID: "u1", Name: "Corrupted", Meta: bad}); err == nil {
			t.Fatalf("badMetas[%d]: expected HeartbeatChannelChecked error", i)
		}
		// Unchecked Heartbeat must also ignore invalid meta and leave Alice intact.
		hub.Heartbeat(presence.Member{ID: "u1", Name: "Corrupted", Meta: bad})
	}

	// Previously stored Alice must remain unchanged and SSE stream must continue receiving live events!
	if snap := hub.Snapshot(); snap.Count != 1 || snap.Members[0].Name != "Alice" {
		t.Fatalf("invalid metadata corrupted existing member state: %+v", snap)
	}
	hub.Heartbeat(presence.Member{ID: "u2", Name: "Bob"})
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"Bob"`)
	}, "live Bob after rejected metadata")
	cancel()
}

func TestNewCheckedValidationAndStandaloneNewSanitization(t *testing.T) {
	t.Parallel()

	invalidCases := []struct {
		name string
		fn   func(*presence.Config)
	}{
		{"negative_online", func(c *presence.Config) { c.OnlineWindow = -time.Second }},
		{"negative_away", func(c *presence.Config) { c.AwayWindow = -time.Second }},
		{"negative_typing", func(c *presence.Config) { c.TypingTTL = -time.Second }},
		{"negative_keepalive", func(c *presence.Config) { c.KeepAlive = -time.Second }},
		{"negative_buffer", func(c *presence.Config) { c.SubscriberBuffer = -1 }},
		{"negative_max_members", func(c *presence.Config) { c.MaxSnapshotMembers = -1 }},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := presence.NewChecked(tc.fn, func(c *presence.Config) { c.EvictInterval = -1 }); err == nil {
				t.Errorf("NewChecked(%s): expected validation error, got nil", tc.name)
			}
		})
	}

	// Standalone New sanitizes negative OnlineWindow/AwayWindow so members are still online.
	hub := presence.New(func(c *presence.Config) {
		c.OnlineWindow = -10 * time.Second
		c.AwayWindow = -5 * time.Second
		c.EvictInterval = -1
	})
	defer hub.Close()
	if st := hub.Heartbeat(presence.Member{ID: "u1", Name: "Alice"}); st != presence.StatusOnline {
		t.Fatalf("standalone New with negative windows returned %q, want online", st)
	}
}

func TestMaxSnapshotMembersPreservesCompleteCompactPresence(t *testing.T) {
	t.Parallel()

	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.MaxSnapshotMembers = 3
	})
	defer hub.Close()

	for i := range 20 {
		hub.Heartbeat(presence.Member{
			ID:   fmt.Sprintf("u-%02d", i),
			Name: fmt.Sprintf("User %02d", i),
			Meta: map[string]any{"tags": []string{"a", "b", "c"}},
		})
	}

	snap := hub.Snapshot()
	if len(snap.Members) != 3 {
		t.Fatalf("len(Members) = %d, want 3", len(snap.Members))
	}
	if cap(snap.Members) != 3 {
		t.Fatalf("cap(Members) = %d, want 3 (should not retain full backing array)", cap(snap.Members))
	}
	if len(snap.Presence) != 20 || snap.Count != 20 {
		t.Fatalf("Presence len=%d Count=%d, want 20", len(snap.Presence), snap.Count)
	}
}

func BenchmarkSnapshotMaxMembers(b *testing.B) {
	hub := presence.New(func(cfg *presence.Config) {
		cfg.EvictInterval = -1
		cfg.MaxSnapshotMembers = 10
	})
	defer hub.Close()

	for i := range 500 {
		hub.Heartbeat(presence.Member{
			ID:   fmt.Sprintf("u-%04d", i),
			Name: fmt.Sprintf("User %04d", i),
			Meta: map[string]any{
				"roles": []string{"member", "builder", "mentor"},
				"prefs": map[string]any{"theme": "dark", "compact": true},
			},
		})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := hub.Snapshot()
		if len(snap.Members) != 10 || snap.Count != 500 {
			b.Fatalf("unexpected snap: members=%d count=%d", len(snap.Members), snap.Count)
		}
	}
}
