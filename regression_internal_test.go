package presence

import (
	"sync"
	"testing"
	"time"
)

func TestLazyEvictionPrunesBackingMaps(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(d)
	}

	hub := New(func(cfg *Config) {
		cfg.Now = clock
		cfg.OnlineWindow = 30 * time.Second
		cfg.AwayWindow = 30 * time.Second
		cfg.TypingTTL = 10 * time.Second
		cfg.EvictInterval = -1 // background ticker disabled -> lazy eviction
	})
	defer hub.Close()

	hub.Heartbeat(Member{ID: "u1", Name: "Alice"})
	hub.HeartbeatChannel("room-1", Member{ID: "u1", Name: "Alice"})
	hub.SetTyping("room-1", "u1", "Alice", 10*time.Second)

	// Advance past VisibleWindow (60s) and TypingTTL (10s).
	advance(90 * time.Second)

	// Invoking read paths must trigger opportunistic lazy eviction and prune maps.
	if got := hub.Count(); got != 0 {
		t.Fatalf("Count = %d, want 0", got)
	}

	hub.mu.RLock()
	mLen := len(hub.members)
	cLen := len(hub.channelMembers)
	tLen := len(hub.typing)
	hub.mu.RUnlock()
	if mLen != 0 || cLen != 0 || tLen != 0 {
		t.Fatalf("lazy eviction did not prune backing maps: members=%d channels=%d typing=%d", mLen, cLen, tLen)
	}

	if evM, evT := hub.EvictNow(); evM != 0 || evT != 0 {
		t.Fatalf("expected EvictNow=(0,0) after lazy eviction, got (%d,%d)", evM, evT)
	}
}

func TestConcurrentCloseWaitsForCompletionBarrier(t *testing.T) {
	t.Parallel()

	hub := New(func(cfg *Config) {
		cfg.EvictInterval = -1
	})

	inFilter := make(chan struct{})
	releaseFilter := make(chan struct{})

	sub := hub.Subscribe(WithMemberFilter(func(m Member) bool {
		if m.ID == "u1" {
			close(inFilter)
			<-releaseFilter
		}
		return true
	}))
	defer sub.Close()

	go hub.Heartbeat(Member{ID: "u1", Name: "Alice"})
	<-inFilter

	close1Done := make(chan struct{})
	close2Done := make(chan struct{})

	go func() {
		_ = hub.Close()
		close(close1Done)
	}()
	// Give close1 a moment to enter closeOnce and block on drainDone.
	time.Sleep(20 * time.Millisecond)

	go func() {
		_ = hub.Close()
		close(close2Done)
	}()

	// Neither Close call may return until shutdown finishes!
	select {
	case <-close2Done:
		t.Fatal("second concurrent Close returned before first Close completed shutdown")
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseFilter)

	select {
	case <-close1Done:
	case <-time.After(time.Second):
		t.Fatal("first Close did not finish")
	}
	select {
	case <-close2Done:
	case <-time.After(time.Second):
		t.Fatal("second Close did not finish")
	}
}

func TestCloneMetaCyclicContainers(t *testing.T) {
	t.Parallel()

	// Cyclic map + cyclic slice + cyclic pointer must clone without infinite recursion.
	type node struct {
		Name string
		Next *node
	}
	n := &node{Name: "root"}
	n.Next = n

	cyclicMap := map[string]any{"k": "v"}
	cyclicMap["self"] = cyclicMap

	cyclicSlice := make([]any, 1)
	cyclicSlice[0] = cyclicSlice

	cloned := cloneMetaMap(map[string]any{
		"m": cyclicMap,
		"s": cyclicSlice,
		"n": n,
	}, nil)

	cm := cloned["m"].(map[string]any)
	if cm["k"] != "v" || cm["self"].(map[string]any)["k"] != "v" {
		t.Fatalf("cyclic map clone unexpected: %+v", cm)
	}
	cyclicMap["k"] = "mutated"
	if cm["k"] != "v" {
		t.Fatal("cyclic map clone aliased original")
	}

	cn := cloned["n"].(*node)
	if cn == n || cn.Next != cn || cn.Name != "root" {
		t.Fatalf("cyclic pointer clone broken: %+v", cn)
	}
}
