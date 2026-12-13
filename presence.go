// Package presence provides a goroutine-native real-time presence and typing
// indicator hub with SSE fanout and optional Laravel Go package integration.
//
// It works both as a standalone Go library (via [New]) and as an idiomatic
// [laravel.Package] installed in laravel.Options.Packages (accessed via [From]).
package presence

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// Default timing constants matching Tinkerer Club presence and DM typing windows.
const (
	DefaultOnlineWindow       = time.Minute
	DefaultAwayWindow         = time.Minute
	DefaultHeartbeatInterval  = 20 * time.Second
	DefaultTypingTTL          = 7 * time.Second
	DefaultKeepAlive          = 15 * time.Second
	DefaultWriteTimeout       = 15 * time.Second
	DefaultEvictInterval      = 2 * time.Second
	DefaultSubscriberBuffer   = 32
	DefaultMaxSnapshotMembers = 0 // 0 means unlimited
)

// Status represents a member's derived presence state.
type Status string

const (
	StatusOnline  Status = "online"
	StatusAway    Status = "away"
	StatusOffline Status = "offline"
)

// EventType identifies the kind of event delivered to subscribers.
type EventType string

const (
	EventPresence        EventType = "presence"
	EventTyping          EventType = "typing"
	EventChannelPresence EventType = "channel_presence"
)

// Member represents a tracked user's presence state and profile metadata.
// JSON tags match the Tinkerer Club /api/presence/stream payload shape.
type Member struct {
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	Username       string         `json:"username,omitempty"`
	Image          string         `json:"image,omitempty"`
	AvatarImageURL string         `json:"avatarImageUrl,omitempty"`
	GravatarURL    string         `json:"gravatarUrl,omitempty"`
	IsMobile       bool           `json:"isMobile"`
	LastSeenAt     time.Time      `json:"lastSeenAt"`
	Status         Status         `json:"status"`
	Meta           map[string]any `json:"meta,omitempty"`
}

// PresenceEntry is the compact per-user presence record included alongside
// full Member details in SSE snapshots.
type PresenceEntry struct {
	ID       string `json:"id"`
	IsMobile bool   `json:"isMobile"`
	Status   Status `json:"status"`
}

// Snapshot is the global presence payload broadcast over SSE and returned by
// [Hub.Snapshot]. Members and Presence are always non-nil, deterministically
// sorted slices.
type Snapshot struct {
	Members  []Member        `json:"members"`
	Presence []PresenceEntry `json:"presence"`
	Count    int             `json:"count"`
}

// ChannelSnapshot is the presence payload for a specific room or event channel.
type ChannelSnapshot struct {
	ChannelID string   `json:"channelId"`
	Members   []Member `json:"members"`
	Count     int      `json:"count"`
}

// TypingEntry describes an active typing indicator for a user inside a channel.
type TypingEntry struct {
	ChannelID string    `json:"channelId"`
	UserID    string    `json:"userId"`
	UserName  string    `json:"userName,omitempty"`
	TypingAt  time.Time `json:"typingAt"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// TypingUpdate is broadcast to subscribers when typing state in a channel changes.
type TypingUpdate struct {
	ChannelID string        `json:"channelId"`
	Typing    []TypingEntry `json:"typing"`
}

// Event is pushed over subscriber channels and SSE streams.
type Event struct {
	Type            EventType        `json:"type"`
	ChannelID       string           `json:"channelId,omitempty"`
	Snapshot        *Snapshot        `json:"snapshot,omitempty"`
	ChannelSnapshot *ChannelSnapshot `json:"channelSnapshot,omitempty"`
	Typing          *TypingUpdate    `json:"typing,omitempty"`
}

// Config configures a [Hub].
type Config struct {
	// OnlineWindow is how long after a heartbeat a member remains "online".
	// PRESENCE_ONLINE_WINDOW sets it (default 1m).
	OnlineWindow time.Duration

	// AwayWindow is how long after OnlineWindow a member remains "away" before
	// being evicted as "offline". Set to 0 for immediate offline eviction once
	// OnlineWindow elapses. PRESENCE_AWAY_WINDOW sets it (default 1m).
	AwayWindow time.Duration

	// TypingTTL is the default duration for typing indicators when SetTyping
	// is called with ttl <= 0. PRESENCE_TYPING_TTL sets it (default 7s).
	TypingTTL time.Duration

	// EvictInterval controls how often the background goroutine sweeps expired
	// members and typing indicators. Set to a negative value to disable the
	// background ticker (eviction still happens lazily and via EvictNow).
	// PRESENCE_EVICT_INTERVAL sets it (default 2s).
	EvictInterval time.Duration

	// KeepAlive is how often SSE streams emit keepalive comments during idle
	// periods. PRESENCE_KEEPALIVE sets it (default 15s).
	KeepAlive time.Duration

	// WriteTimeout is the per-frame write/flush deadline used by ServeSSE so a
	// stalled client cannot pin handler goroutines indefinitely. Set to a
	// negative duration to disable deadlines. Default 15s.
	WriteTimeout time.Duration

	// SubscriberBuffer is the per-subscriber channel capacity before slow
	// subscribers drop stale events. Default 32.
	SubscriberBuffer int

	// MaxSnapshotMembers caps the Members slice in Snapshot when > 0.
	// Presence always includes all visible members. Default 0 (unlimited).
	MaxSnapshotMembers int

	// RoutePrefix, when non-empty during Register, mounts GET <RoutePrefix>/stream
	// on the Laravel API router (e.g. "/presence"). Empty leaves route mounting
	// to the application. PRESENCE_ROUTE_PREFIX sets it.
	RoutePrefix string

	// AuthorizeChannel, when set, is called by Hub.Stream for every requested
	// ?channel= query parameter; unauthorized requests receive 403 Forbidden.
	AuthorizeChannel func(r *web.Request, channelID string) bool

	// OnSSEError, when set, is called when ServeSSE fails to serialize or write
	// an SSE event frame.
	OnSSEError func(err error)

	// Now optionally overrides the clock (defaults to time.Now), useful in tests.
	Now func() time.Time
}

// DefaultConfig returns a [Config] populated with Tinkerer Club defaults.
func DefaultConfig() Config {
	return Config{
		OnlineWindow:       DefaultOnlineWindow,
		AwayWindow:         DefaultAwayWindow,
		TypingTTL:          DefaultTypingTTL,
		EvictInterval:      DefaultEvictInterval,
		KeepAlive:          DefaultKeepAlive,
		WriteTimeout:       DefaultWriteTimeout,
		SubscriberBuffer:   DefaultSubscriberBuffer,
		MaxSnapshotMembers: DefaultMaxSnapshotMembers,
	}
}

// VisibleWindow returns the total duration a member remains visible
// (online + away) before transitioning to offline.
func (c Config) VisibleWindow() time.Duration {
	return c.OnlineWindow + c.AwayWindow
}

func (c Config) validate() error {
	if c.OnlineWindow <= 0 {
		return errors.New("presence: OnlineWindow must be positive")
	}
	if c.AwayWindow < 0 {
		return errors.New("presence: AwayWindow cannot be negative")
	}
	if c.TypingTTL <= 0 {
		return errors.New("presence: TypingTTL must be positive")
	}
	if c.KeepAlive <= 0 {
		return errors.New("presence: KeepAlive must be positive")
	}
	if c.SubscriberBuffer <= 0 {
		return errors.New("presence: SubscriberBuffer must be positive")
	}
	if c.MaxSnapshotMembers < 0 {
		return errors.New("presence: MaxSnapshotMembers cannot be negative")
	}
	return nil
}

// Hub tracks online members, channel presence, and typing indicators in memory
// with real-time pub/sub fanout to SSE clients. Hub implements [laravel.Package].
type Hub struct {
	configure []func(*Config)

	// Lock ordering:
	//   - loopMu -> mu -> dispatchMu
	//   - dispatchMu is only held briefly to enqueue/dequeue fanout jobs and
	//     is NEVER held while invoking subscriber callbacks or acquiring mu.
	mu             sync.RWMutex
	cfg            Config
	members        map[string]*memberRecord
	channelMembers map[string]map[string]*memberRecord
	typing         map[string]map[string]TypingEntry
	subscribers    map[uint64]*subscriber
	nextSubID      uint64
	closed         bool
	lastLazyEvict  time.Time

	dispatchMu  sync.Mutex
	fanoutQueue []fanoutJob
	draining    bool
	drainDone   chan struct{}

	// closeOnce ensures concurrent Close calls share a single completion barrier.
	closeOnce sync.Once

	// evict goroutine lifecycle (protected by loopMu)
	loopMu   sync.Mutex
	loopStop chan struct{}
	loopDone chan struct{}
	loopInt  time.Duration
}

type memberRecord struct {
	member Member
	// forcedAway is true when a heartbeat explicitly marked StatusAway.
	forcedAway bool
}

// NewChecked creates a new [Hub] with [DefaultConfig] modified by configure
// functions, validates the resulting configuration, and starts the background
// TTL eviction goroutine (unless EvictInterval < 0).
func NewChecked(configure ...func(*Config)) (*Hub, error) {
	cfg := normalizeConfig(DefaultConfig(), configure)
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return newHub(cfg, configure), nil
}

// New creates a new [Hub] with [DefaultConfig] modified by configure functions
// and starts its background TTL eviction goroutine (unless EvictInterval < 0).
// Invalid negative configuration values are sanitized to safe defaults for
// standalone use; use [NewChecked] to fail fast on invalid configuration.
// Call [Hub.Close] when shutting down to stop the background goroutine cleanly.
func New(configure ...func(*Config)) *Hub {
	cfg := sanitizeConfig(normalizeConfig(DefaultConfig(), configure))
	return newHub(cfg, configure)
}

func newHub(cfg Config, configure []func(*Config)) *Hub {
	h := &Hub{
		configure:      append([]func(*Config){}, configure...),
		cfg:            cfg,
		members:        make(map[string]*memberRecord),
		channelMembers: make(map[string]map[string]*memberRecord),
		typing:         make(map[string]map[string]TypingEntry),
		subscribers:    make(map[uint64]*subscriber),
	}
	if cfg.EvictInterval > 0 {
		h.startEvictLoop(cfg.EvictInterval)
	}
	return h
}

func sanitizeConfig(cfg Config) Config {
	if cfg.OnlineWindow <= 0 {
		cfg.OnlineWindow = DefaultOnlineWindow
	}
	if cfg.AwayWindow < 0 {
		cfg.AwayWindow = 0
	}
	if cfg.TypingTTL <= 0 {
		cfg.TypingTTL = DefaultTypingTTL
	}
	if cfg.KeepAlive <= 0 {
		cfg.KeepAlive = DefaultKeepAlive
	}
	if cfg.SubscriberBuffer <= 0 {
		cfg.SubscriberBuffer = DefaultSubscriberBuffer
	}
	if cfg.MaxSnapshotMembers < 0 {
		cfg.MaxSnapshotMembers = 0
	}
	return cfg
}

func normalizeConfig(base Config, configure []func(*Config)) Config {
	cfg := base
	for _, fn := range configure {
		if fn != nil {
			fn(&cfg)
		}
	}
	if cfg.OnlineWindow == 0 {
		cfg.OnlineWindow = DefaultOnlineWindow
	}
	if cfg.TypingTTL == 0 {
		cfg.TypingTTL = DefaultTypingTTL
	}
	if cfg.EvictInterval == 0 {
		cfg.EvictInterval = DefaultEvictInterval
	}
	if cfg.KeepAlive == 0 {
		cfg.KeepAlive = DefaultKeepAlive
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.SubscriberBuffer == 0 {
		cfg.SubscriberBuffer = DefaultSubscriberBuffer
	}
	return cfg
}

// Register installs the hub into a Laravel application as a service accessible
// via [From]. It reads PRESENCE_* environment variables before applying any
// configure functions passed to [New], validates settings, and optionally
// registers the SSE stream route when RoutePrefix is configured.
//
// Register is safe to call multiple times on the same Hub.
func (h *Hub) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := DefaultConfig()
	cfg.OnlineWindow = parseDurationEnv(env, "PRESENCE_ONLINE_WINDOW", cfg.OnlineWindow)
	cfg.AwayWindow = parseDurationEnv(env, "PRESENCE_AWAY_WINDOW", cfg.AwayWindow)
	cfg.TypingTTL = parseDurationEnv(env, "PRESENCE_TYPING_TTL", cfg.TypingTTL)
	cfg.EvictInterval = parseDurationEnv(env, "PRESENCE_EVICT_INTERVAL", cfg.EvictInterval)
	cfg.KeepAlive = parseDurationEnv(env, "PRESENCE_KEEPALIVE", cfg.KeepAlive)
	cfg.MaxSnapshotMembers = env.Int("PRESENCE_MAX_SNAPSHOT_MEMBERS", cfg.MaxSnapshotMembers)
	cfg.RoutePrefix = env.String("PRESENCE_ROUTE_PREFIX", cfg.RoutePrefix)

	cfg = normalizeConfig(cfg, h.configure)
	if err := cfg.validate(); err != nil {
		return err
	}

	h.mu.Lock()
	h.ensureMapsLocked()
	closed := h.closed
	h.cfg = cfg
	h.mu.Unlock()

	if !closed {
		if cfg.EvictInterval > 0 {
			h.startEvictLoop(cfg.EvictInterval)
		} else {
			h.stopEvictLoop()
		}
	}

	app.Services(h)

	if cfg.RoutePrefix != "" {
		prefix := cfg.RoutePrefix
		app.API(func(route *routing.Router, _ *config.Config) {
			route.Prefix(prefix).Name("presence.").Group(func(r *routing.Router) {
				r.Get("/stream", h.Stream).Name("stream").Timeout(0)
			})
		})
	}

	return nil
}

// From returns the [Hub] registered in ctx's Laravel application.
func From(ctx context.Context) *Hub {
	return laravel.ServicesOf[*Hub](ctx)
}

// Config returns a copy of the hub's active configuration.
func (h *Hub) Config() Config {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.cfg
}

// Close stops the background eviction goroutine and closes all active
// subscriber streams. Concurrent callers wait until shutdown completes.
func (h *Hub) Close() error {
	h.closeOnce.Do(func() {
		h.mu.Lock()
		h.closed = true
		subs := make([]*subscriber, 0, len(h.subscribers))
		for id, sub := range h.subscribers {
			subs = append(subs, sub)
			delete(h.subscribers, id)
		}
		h.mu.Unlock()

		h.stopEvictLoop()

		for _, sub := range subs {
			sub.close()
		}

		h.dispatchMu.Lock()
		drainDone := h.drainDone
		h.dispatchMu.Unlock()
		if drainDone != nil {
			<-drainDone
		}
	})
	return nil
}

func (h *Hub) isClosed() bool {
	h.mu.RLock()
	closed := h.closed
	h.mu.RUnlock()
	return closed
}

func (h *Hub) startEvictLoop(interval time.Duration) {
	h.loopMu.Lock()
	defer h.loopMu.Unlock()

	if h.isClosed() {
		return
	}

	if h.loopStop != nil {
		if h.loopInt == interval {
			return
		}
		stop := h.loopStop
		done := h.loopDone
		h.loopStop = nil
		h.loopDone = nil
		close(stop)
		<-done
	}

	if h.isClosed() {
		return
	}

	stop := make(chan struct{})
	done := make(chan struct{})
	h.loopStop = stop
	h.loopDone = done
	h.loopInt = interval

	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				h.EvictNow()
			}
		}
	}()
}

func (h *Hub) stopEvictLoop() {
	h.loopMu.Lock()
	defer h.loopMu.Unlock()

	stop := h.loopStop
	done := h.loopDone
	h.loopStop = nil
	h.loopDone = nil
	h.loopInt = 0

	if stop != nil {
		close(stop)
		<-done
	}
}

func (h *Hub) nowLocked() time.Time {
	if h.cfg.Now != nil {
		return h.cfg.Now().UTC()
	}
	return time.Now().UTC()
}

func parseDurationEnv(env *config.Env, key string, fallback time.Duration) time.Duration {
	return env.Value(key, fallback, func(raw string) (time.Duration, error) {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return 0, fmt.Errorf("isn't a valid Go duration (e.g. 30s, 1m)")
		}
		return d, nil
	})
}
