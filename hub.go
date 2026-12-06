package presence

import (
	"cmp"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

// SubscribeOption configures a subscriber or SSE stream.
type SubscribeOption func(*subscribeOptions)

type subscribeOptions struct {
	channels        map[string]struct{}
	channelOnly     bool
	excludeUsers    map[string]struct{}
	memberFilter    func(Member) bool
	keepAlive       time.Duration
	writeTimeout    time.Duration
	initialSnapshot bool
	rawMessageEvent bool
}

func defaultSubscribeOptions(cfg Config) subscribeOptions {
	ka := cfg.KeepAlive
	if ka <= 0 {
		ka = DefaultKeepAlive
	}
	wt := cfg.WriteTimeout
	if wt == 0 {
		wt = DefaultWriteTimeout
	}
	return subscribeOptions{
		keepAlive:       ka,
		writeTimeout:    wt,
		initialSnapshot: true,
	}
}

// WithChannel subscribes to typing and channel-presence events for channelID
// in addition to global presence updates. May be specified multiple times.
func WithChannel(channelID string) SubscribeOption {
	return func(o *subscribeOptions) {
		if channelID == "" {
			return
		}
		if o.channels == nil {
			o.channels = make(map[string]struct{})
		}
		o.channels[channelID] = struct{}{}
	}
}

// WithChannels subscribes to typing and channel-presence events for the given
// channels in addition to global presence updates.
func WithChannels(channelIDs ...string) SubscribeOption {
	return func(o *subscribeOptions) {
		for _, id := range channelIDs {
			if id == "" {
				continue
			}
			if o.channels == nil {
				o.channels = make(map[string]struct{})
			}
			o.channels[id] = struct{}{}
		}
	}
}

// WithChannelOnly restricts the subscription to events belonging to channelID
// (typing and channel presence) and suppresses global presence broadcasts.
func WithChannelOnly(channelID string) SubscribeOption {
	return func(o *subscribeOptions) {
		if channelID == "" {
			return
		}
		if o.channels == nil {
			o.channels = make(map[string]struct{})
		}
		o.channels[channelID] = struct{}{}
		o.channelOnly = true
	}
}

// WithExcludeUsers hides the specified user IDs (e.g. blocked or muted users)
// from presence snapshots and typing updates delivered to this subscriber.
func WithExcludeUsers(userIDs ...string) SubscribeOption {
	return func(o *subscribeOptions) {
		if len(userIDs) == 0 {
			return
		}
		if o.excludeUsers == nil {
			o.excludeUsers = make(map[string]struct{}, len(userIDs))
		}
		for _, id := range userIDs {
			if id != "" {
				o.excludeUsers[id] = struct{}{}
			}
		}
	}
}

// WithMemberFilter filters which members appear in presence snapshots sent to
// this subscriber.
func WithMemberFilter(fn func(Member) bool) SubscribeOption {
	return func(o *subscribeOptions) {
		o.memberFilter = fn
	}
}

// WithKeepAlive overrides the SSE keepalive comment interval for a stream.
func WithKeepAlive(d time.Duration) SubscribeOption {
	return func(o *subscribeOptions) {
		if d > 0 {
			o.keepAlive = d
		}
	}
}

// WithWriteTimeout overrides the per-frame write/flush deadline for ServeSSE.
// Pass a negative duration to disable deadlines for this stream.
func WithWriteTimeout(d time.Duration) SubscribeOption {
	return func(o *subscribeOptions) {
		if d != 0 {
			o.writeTimeout = d
		}
	}
}

// WithInitialSnapshot controls whether a newly connected SSE stream immediately
// receives the current presence (and channel) snapshot. Defaults to true.
func WithInitialSnapshot(enabled bool) SubscribeOption {
	return func(o *subscribeOptions) {
		o.initialSnapshot = enabled
	}
}

// WithRawMessageEvent omits the SSE "event:" line on global presence snapshots
// in ServeSSE so EventSource.onmessage handlers receive raw Snapshot JSON
// directly (matching Tinkerer Club's /api/presence/stream).
func WithRawMessageEvent() SubscribeOption {
	return func(o *subscribeOptions) {
		o.rawMessageEvent = true
	}
}

// Subscription represents an active pub/sub listener on a [Hub].
type Subscription struct {
	sub    *subscriber
	cancel func()
}

// Events returns a read-only channel delivering presence and typing events.
// The channel closes when the subscription is canceled or the [Hub] is closed.
func (s *Subscription) Events() <-chan Event {
	return s.sub.ch
}

// Close unsubscribes from the hub and closes the Events channel.
func (s *Subscription) Close() {
	s.cancel()
}

type subscriber struct {
	id   uint64
	opts subscribeOptions
	ch   chan Event

	mu     sync.Mutex
	closed bool
}

type eventKey struct {
	typ       EventType
	channelID string
}

func (s *subscriber) send(ev Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	select {
	case s.ch <- ev:
		return
	default:
	}

	// Buffer is full: drain and coalesce by (EventType, ChannelID), keeping only
	// the newest snapshot per topic so unrelated bursts cannot permanently drop
	// another channel's final state.
	capacity := cap(s.ch)
	if capacity <= 0 {
		return
	}
	queued := make([]Event, 0, capacity+1)
drain:
	for {
		select {
		case old := <-s.ch:
			queued = append(queued, old)
		default:
			break drain
		}
	}
	queued = append(queued, ev)

	// Keep the latest occurrence of each (Type, ChannelID) preserving order of latest updates.
	lastIdx := make(map[eventKey]int, len(queued))
	for i, item := range queued {
		lastIdx[eventKey{typ: item.Type, channelID: item.ChannelID}] = i
	}
	coalesced := make([]Event, 0, len(lastIdx))
	for i, item := range queued {
		if lastIdx[eventKey{typ: item.Type, channelID: item.ChannelID}] == i {
			coalesced = append(coalesced, item)
		}
	}
	if len(coalesced) > capacity {
		coalesced = coalesced[len(coalesced)-capacity:]
	}
	for _, item := range coalesced {
		select {
		case s.ch <- item:
		default:
		}
	}
}

func (s *subscriber) close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
	s.mu.Unlock()
}

func (s *subscriber) wantsChannel(channelID string) bool {
	_, ok := s.opts.channels[channelID]
	return ok
}

func (s *subscriber) filterMember(m Member) bool {
	if _, excluded := s.opts.excludeUsers[m.ID]; excluded {
		return false
	}
	if s.opts.memberFilter != nil && !s.opts.memberFilter(m) {
		return false
	}
	return true
}

func (s *subscriber) filterTyping(entries []TypingEntry) []TypingEntry {
	if len(s.opts.excludeUsers) == 0 {
		if len(entries) == 0 {
			return []TypingEntry{}
		}
		return slices.Clone(entries)
	}
	out := make([]TypingEntry, 0, len(entries))
	for _, entry := range entries {
		if _, excluded := s.opts.excludeUsers[entry.UserID]; !excluded {
			out = append(out, entry)
		}
	}
	return out
}

func (h *Hub) ensureMapsLocked() {
	if h.members == nil {
		h.members = make(map[string]*memberRecord)
	}
	if h.channelMembers == nil {
		h.channelMembers = make(map[string]map[string]*memberRecord)
	}
	if h.typing == nil {
		h.typing = make(map[string]map[string]TypingEntry)
	}
	if h.subscribers == nil {
		h.subscribers = make(map[uint64]*subscriber)
	}
}

func (h *Hub) snapshotSubscribersLocked() []*subscriber {
	if len(h.subscribers) == 0 {
		return nil
	}
	subs := make([]*subscriber, 0, len(h.subscribers))
	for _, sub := range h.subscribers {
		subs = append(subs, sub)
	}
	return subs
}

// Heartbeat records or refreshes a member's presence and returns their
// resulting [Status]. Passing StatusOffline removes the member immediately
// (equivalent to [Hub.Leave]).
func (h *Hub) Heartbeat(member Member) Status {
	if member.ID == "" {
		return StatusOffline
	}
	if member.Status == StatusOffline {
		h.Leave(member.ID)
		return StatusOffline
	}

	h.fanoutMu.Lock()
	defer h.fanoutMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return StatusOffline
	}
	h.ensureMapsLocked()

	now := h.nowLocked()
	if member.LastSeenAt.IsZero() {
		member.LastSeenAt = now
	} else {
		member.LastSeenAt = member.LastSeenAt.UTC()
	}

	rec := &memberRecord{
		member:     cloneMember(member),
		forcedAway: member.Status == StatusAway,
	}
	status := computeStatus(rec, now, h.cfg)
	if status == StatusOffline {
		_, existed := h.members[member.ID]
		delete(h.members, member.ID)
		var baseMembers []Member
		var subs []*subscriber
		maxMembers := h.cfg.MaxSnapshotMembers
		if existed && len(h.subscribers) > 0 {
			baseMembers = h.visibleMembersLocked(now)
			subs = h.snapshotSubscribersLocked()
		}
		h.mu.Unlock()
		if len(subs) > 0 {
			fanoutPresence(baseMembers, maxMembers, subs)
		}
		return StatusOffline
	}
	rec.member.Status = status

	prev, existed := h.members[member.ID]
	changed := !existed || !sameVisibleMember(prev.member, rec.member)
	h.members[member.ID] = rec
	var baseMembers []Member
	var subs []*subscriber
	maxMembers := h.cfg.MaxSnapshotMembers
	if changed && len(h.subscribers) > 0 {
		baseMembers = h.visibleMembersLocked(now)
		subs = h.snapshotSubscribersLocked()
	}
	h.mu.Unlock()

	if len(subs) > 0 {
		fanoutPresence(baseMembers, maxMembers, subs)
	}
	return status
}

type channelFanout struct {
	channelID string
	members   []Member
}

type typingFanout struct {
	channelID string
	entries   []TypingEntry
}

// Leave removes a member from global presence, all channel presence rosters,
// and any active typing indicators, broadcasting updates to subscribers.
func (h *Hub) Leave(userID string) {
	if userID == "" {
		return
	}

	h.fanoutMu.Lock()
	defer h.fanoutMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}

	now := h.nowLocked()
	hasSubs := len(h.subscribers) > 0
	var subs []*subscriber
	if hasSubs {
		subs = h.snapshotSubscribersLocked()
	}

	var sendPresence bool
	var baseMembers []Member
	maxMembers := h.cfg.MaxSnapshotMembers
	if _, existed := h.members[userID]; existed {
		delete(h.members, userID)
		if hasSubs {
			sendPresence = true
			baseMembers = h.visibleMembersLocked(now)
		}
	}

	var chUpdates []channelFanout
	for channelID, roster := range h.channelMembers {
		if _, existed := roster[userID]; existed {
			delete(roster, userID)
			if len(roster) == 0 {
				delete(h.channelMembers, channelID)
			}
			if hasSubs {
				chUpdates = append(chUpdates, channelFanout{
					channelID: channelID,
					members:   h.channelMembersLocked(channelID, now, nil),
				})
			}
		}
	}

	var typingUpdates []typingFanout
	for channelID, entries := range h.typing {
		if _, existed := entries[userID]; existed {
			delete(entries, userID)
			if len(entries) == 0 {
				delete(h.typing, channelID)
			}
			if hasSubs {
				typingUpdates = append(typingUpdates, typingFanout{
					channelID: channelID,
					entries:   h.typingInLocked(channelID, now),
				})
			}
		}
	}
	h.mu.Unlock()

	if sendPresence {
		fanoutPresence(baseMembers, maxMembers, subs)
	}
	for _, u := range chUpdates {
		fanoutChannelPresence(u.channelID, u.members, subs)
	}
	for _, u := range typingUpdates {
		fanoutTyping(u.channelID, u.entries, subs)
	}
}

// HeartbeatChannel records or refreshes a member's presence within a specific
// room/event channel (e.g. live event chat or coworking room).
func (h *Hub) HeartbeatChannel(channelID string, member Member) Status {
	if channelID == "" || member.ID == "" {
		return StatusOffline
	}
	if member.Status == StatusOffline {
		h.LeaveChannel(channelID, member.ID)
		return StatusOffline
	}

	h.fanoutMu.Lock()
	defer h.fanoutMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return StatusOffline
	}
	h.ensureMapsLocked()

	now := h.nowLocked()
	if member.LastSeenAt.IsZero() {
		member.LastSeenAt = now
	} else {
		member.LastSeenAt = member.LastSeenAt.UTC()
	}

	rec := &memberRecord{
		member:     cloneMember(member),
		forcedAway: member.Status == StatusAway,
	}
	status := computeStatus(rec, now, h.cfg)
	if status == StatusOffline {
		var sendCh bool
		var chMembers []Member
		var subs []*subscriber
		if roster, ok := h.channelMembers[channelID]; ok {
			if _, existed := roster[member.ID]; existed {
				delete(roster, member.ID)
				if len(roster) == 0 {
					delete(h.channelMembers, channelID)
				}
				if len(h.subscribers) > 0 {
					sendCh = true
					chMembers = h.channelMembersLocked(channelID, now, nil)
					subs = h.snapshotSubscribersLocked()
				}
			}
		}
		h.mu.Unlock()
		if sendCh {
			fanoutChannelPresence(channelID, chMembers, subs)
		}
		return StatusOffline
	}
	rec.member.Status = status

	roster := h.channelMembers[channelID]
	if roster == nil {
		roster = make(map[string]*memberRecord)
		h.channelMembers[channelID] = roster
	}
	prev, existed := roster[member.ID]
	changed := !existed || !sameVisibleMember(prev.member, rec.member)
	roster[member.ID] = rec
	var sendCh bool
	var chMembers []Member
	var subs []*subscriber
	if changed && len(h.subscribers) > 0 {
		sendCh = true
		chMembers = h.channelMembersLocked(channelID, now, nil)
		subs = h.snapshotSubscribersLocked()
	}
	h.mu.Unlock()

	if sendCh {
		fanoutChannelPresence(channelID, chMembers, subs)
	}
	return status
}

// LeaveChannel removes a member from a specific channel's presence roster.
func (h *Hub) LeaveChannel(channelID, userID string) {
	if channelID == "" || userID == "" {
		return
	}

	h.fanoutMu.Lock()
	defer h.fanoutMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	roster, ok := h.channelMembers[channelID]
	if !ok {
		h.mu.Unlock()
		return
	}
	if _, existed := roster[userID]; !existed {
		h.mu.Unlock()
		return
	}
	delete(roster, userID)
	if len(roster) == 0 {
		delete(h.channelMembers, channelID)
	}
	var chMembers []Member
	var subs []*subscriber
	if len(h.subscribers) > 0 {
		chMembers = h.channelMembersLocked(channelID, h.nowLocked(), nil)
		subs = h.snapshotSubscribersLocked()
	}
	h.mu.Unlock()

	if len(subs) > 0 {
		fanoutChannelPresence(channelID, chMembers, subs)
	}
}

// ChannelMembers returns all non-offline members currently active in channelID,
// sorted deterministically by name then ID.
func (h *Hub) ChannelMembers(channelID string) []Member {
	if channelID == "" {
		return []Member{}
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.channelMembersLocked(channelID, h.nowLocked(), nil)
}

// StatusOf returns the current presence [Status] for userID.
func (h *Hub) StatusOf(userID string) Status {
	if userID == "" {
		return StatusOffline
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	rec, ok := h.members[userID]
	if !ok {
		return StatusOffline
	}
	return computeStatus(rec, h.nowLocked(), h.cfg)
}

// IsOnline reports whether userID is currently in [StatusOnline].
func (h *Hub) IsOnline(userID string) bool {
	return h.StatusOf(userID) == StatusOnline
}

// IsActive reports whether userID is currently visible ([StatusOnline] or [StatusAway]).
func (h *Hub) IsActive(userID string) bool {
	return h.StatusOf(userID) != StatusOffline
}

// OnlineMembers returns all members currently in [StatusOnline], sorted
// deterministically by case-insensitive name then ID.
func (h *Hub) OnlineMembers() []Member {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := h.nowLocked()
	out := make([]Member, 0, len(h.members))
	for _, rec := range h.members {
		if computeStatus(rec, now, h.cfg) == StatusOnline {
			m := cloneMember(rec.member)
			m.Status = StatusOnline
			out = append(out, m)
		}
	}
	sortMembers(out)
	return out
}

// VisibleMembers returns all members currently in [StatusOnline] or [StatusAway],
// sorted deterministically by case-insensitive name then ID.
func (h *Hub) VisibleMembers() []Member {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := h.nowLocked()
	out := make([]Member, 0, len(h.members))
	for _, rec := range h.members {
		status := computeStatus(rec, now, h.cfg)
		if status == StatusOffline {
			continue
		}
		m := cloneMember(rec.member)
		m.Status = status
		out = append(out, m)
	}
	sortMembers(out)
	return out
}

// Count returns the number of members currently in [StatusOnline].
func (h *Hub) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := h.nowLocked()
	n := 0
	for _, rec := range h.members {
		if computeStatus(rec, now, h.cfg) == StatusOnline {
			n++
		}
	}
	return n
}

// VisibleCount returns the number of visible ([StatusOnline] + [StatusAway]) members.
func (h *Hub) VisibleCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	now := h.nowLocked()
	n := 0
	for _, rec := range h.members {
		if computeStatus(rec, now, h.cfg) != StatusOffline {
			n++
		}
	}
	return n
}

// Snapshot returns the current global presence [Snapshot] matching the SSE
// payload format. Optional [SubscribeOption] filters (WithExcludeUsers,
// WithMemberFilter) may be passed.
func (h *Hub) Snapshot(opts ...SubscribeOption) Snapshot {
	h.mu.RLock()
	o := defaultSubscribeOptions(h.cfg)
	baseMembers := h.visibleMembersLocked(h.nowLocked())
	maxMembers := h.cfg.MaxSnapshotMembers
	h.mu.RUnlock()

	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	sub := &subscriber{opts: o}
	return buildSnapshotFromBase(baseMembers, maxMembers, sub)
}

// SetTyping marks userID as actively typing in channelID for ttl (or
// Config.TypingTTL when ttl <= 0) and broadcasts a typing update to matching
// subscribers.
func (h *Hub) SetTyping(channelID, userID, userName string, ttl time.Duration) {
	if channelID == "" || userID == "" {
		return
	}

	h.fanoutMu.Lock()
	defer h.fanoutMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.ensureMapsLocked()

	now := h.nowLocked()
	if ttl <= 0 {
		ttl = h.cfg.TypingTTL
	}
	if ttl <= 0 {
		ttl = DefaultTypingTTL
	}
	entries := h.typing[channelID]
	if entries == nil {
		entries = make(map[string]TypingEntry)
		h.typing[channelID] = entries
	}
	entries[userID] = TypingEntry{
		ChannelID: channelID,
		UserID:    userID,
		UserName:  userName,
		TypingAt:  now,
		ExpiresAt: now.Add(ttl),
	}
	var typingBase []TypingEntry
	var subs []*subscriber
	if len(h.subscribers) > 0 {
		typingBase = h.typingInLocked(channelID, now)
		subs = h.snapshotSubscribersLocked()
	}
	h.mu.Unlock()

	if len(subs) > 0 {
		fanoutTyping(channelID, typingBase, subs)
	}
}

// ClearTyping removes userID's typing indicator in channelID and broadcasts an
// update if the user was typing.
func (h *Hub) ClearTyping(channelID, userID string) {
	if channelID == "" || userID == "" {
		return
	}

	h.fanoutMu.Lock()
	defer h.fanoutMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}

	entries, ok := h.typing[channelID]
	if !ok {
		h.mu.Unlock()
		return
	}
	if _, existed := entries[userID]; !existed {
		h.mu.Unlock()
		return
	}
	delete(entries, userID)
	if len(entries) == 0 {
		delete(h.typing, channelID)
	}
	var typingBase []TypingEntry
	var subs []*subscriber
	if len(h.subscribers) > 0 {
		typingBase = h.typingInLocked(channelID, h.nowLocked())
		subs = h.snapshotSubscribersLocked()
	}
	h.mu.Unlock()

	if len(subs) > 0 {
		fanoutTyping(channelID, typingBase, subs)
	}
}

// TypingIn returns all currently active (non-expired) typing entries in
// channelID, sorted by TypingAt ascending then UserID.
func (h *Hub) TypingIn(channelID string) []TypingEntry {
	if channelID == "" {
		return []TypingEntry{}
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.typingInLocked(channelID, h.nowLocked())
}

// Subscribe registers a real-time subscriber on the hub. Call the returned
// [Subscription.Close] (or cancel function) when finished.
func (h *Hub) Subscribe(opts ...SubscribeOption) *Subscription {
	sub, _ := h.subscribeInternal(false, opts...)
	return sub
}

// subscribeWithInitial atomically registers the subscriber and captures its
// bootstrap state under a single hub lock so queued live events are guaranteed
// to be strictly newer than the initial snapshot, then applies user filters
// outside h.mu.
func (h *Hub) subscribeWithInitial(opts ...SubscribeOption) (*Subscription, []Event) {
	return h.subscribeInternal(true, opts...)
}

func (h *Hub) subscribeInternal(captureInitial bool, opts ...SubscribeOption) (*Subscription, []Event) {
	h.mu.Lock()
	h.ensureMapsLocked()
	o := defaultSubscribeOptions(h.cfg)
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	bufSize := h.cfg.SubscriberBuffer
	if bufSize <= 0 {
		bufSize = DefaultSubscriberBuffer
	}
	sub := &subscriber{
		opts: o,
		ch:   make(chan Event, bufSize),
	}
	if h.closed {
		sub.close()
		h.mu.Unlock()
		return &Subscription{sub: sub, cancel: func() {}}, nil
	}
	h.nextSubID++
	sub.id = h.nextSubID
	h.subscribers[sub.id] = sub

	var (
		basePresence []Member
		maxMembers   = h.cfg.MaxSnapshotMembers
		chBases      []channelFanout
		typingBases  []typingFanout
	)
	if captureInitial && o.initialSnapshot {
		now := h.nowLocked()
		if !o.channelOnly {
			basePresence = h.visibleMembersLocked(now)
		}
		if len(o.channels) > 0 {
			channels := make([]string, 0, len(o.channels))
			for ch := range o.channels {
				channels = append(channels, ch)
			}
			slices.Sort(channels)
			for _, ch := range channels {
				if members := h.channelMembersLocked(ch, now, nil); len(members) > 0 {
					chBases = append(chBases, channelFanout{channelID: ch, members: members})
				}
				if typing := h.typingInLocked(ch, now); len(typing) > 0 {
					typingBases = append(typingBases, typingFanout{channelID: ch, entries: typing})
				}
			}
		}
	}
	h.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			h.mu.Lock()
			delete(h.subscribers, sub.id)
			h.mu.Unlock()
			sub.close()
		})
	}

	var initial []Event
	if captureInitial && o.initialSnapshot {
		if !o.channelOnly {
			snap := buildSnapshotFromBase(basePresence, maxMembers, sub)
			initial = append(initial, Event{
				Type:     EventPresence,
				Snapshot: &snap,
			})
		}
		for _, ch := range chBases {
			members := filterMemberSlice(ch.members, sub)
			if len(members) > 0 {
				initial = append(initial, Event{
					Type:      EventChannelPresence,
					ChannelID: ch.channelID,
					ChannelSnapshot: &ChannelSnapshot{
						ChannelID: ch.channelID,
						Members:   members,
						Count:     len(members),
					},
				})
			}
		}
		for _, tp := range typingBases {
			if typing := sub.filterTyping(tp.entries); len(typing) > 0 {
				initial = append(initial, Event{
					Type:      EventTyping,
					ChannelID: tp.channelID,
					Typing: &TypingUpdate{
						ChannelID: tp.channelID,
						Typing:    typing,
					},
				})
			}
		}
	}

	return &Subscription{sub: sub, cancel: cancel}, initial
}

// EvictNow sweeps expired global members, channel members, and typing
// indicators, transitioning online members to away when OnlineWindow elapses
// and removing offline/expired entries, broadcasting changes to subscribers.
func (h *Hub) EvictNow() (evictedMembers, evictedTyping int) {
	h.fanoutMu.Lock()
	defer h.fanoutMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return 0, 0
	}

	now := h.nowLocked()
	hasSubs := len(h.subscribers) > 0
	var subs []*subscriber
	if hasSubs {
		subs = h.snapshotSubscribersLocked()
	}

	presenceChanged := false
	for id, rec := range h.members {
		status := computeStatus(rec, now, h.cfg)
		if status == StatusOffline {
			delete(h.members, id)
			evictedMembers++
			presenceChanged = true
		} else if status != rec.member.Status {
			rec.member.Status = status
			presenceChanged = true
		}
	}
	var baseMembers []Member
	maxMembers := h.cfg.MaxSnapshotMembers
	if presenceChanged && hasSubs {
		baseMembers = h.visibleMembersLocked(now)
	}

	var chUpdates []channelFanout
	for channelID, roster := range h.channelMembers {
		chChanged := false
		for id, rec := range roster {
			status := computeStatus(rec, now, h.cfg)
			if status == StatusOffline {
				delete(roster, id)
				evictedMembers++
				chChanged = true
			} else if status != rec.member.Status {
				rec.member.Status = status
				chChanged = true
			}
		}
		if len(roster) == 0 {
			delete(h.channelMembers, channelID)
		}
		if chChanged && hasSubs {
			chUpdates = append(chUpdates, channelFanout{
				channelID: channelID,
				members:   h.channelMembersLocked(channelID, now, nil),
			})
		}
	}

	var typingUpdates []typingFanout
	for channelID, entries := range h.typing {
		typingChanged := false
		for userID, entry := range entries {
			if !now.Before(entry.ExpiresAt) {
				delete(entries, userID)
				evictedTyping++
				typingChanged = true
			}
		}
		if len(entries) == 0 {
			delete(h.typing, channelID)
		}
		if typingChanged && hasSubs {
			typingUpdates = append(typingUpdates, typingFanout{
				channelID: channelID,
				entries:   h.typingInLocked(channelID, now),
			})
		}
	}
	h.mu.Unlock()

	if presenceChanged && hasSubs {
		fanoutPresence(baseMembers, maxMembers, subs)
	}
	for _, u := range chUpdates {
		fanoutChannelPresence(u.channelID, u.members, subs)
	}
	for _, u := range typingUpdates {
		fanoutTyping(u.channelID, u.entries, subs)
	}

	return evictedMembers, evictedTyping
}

func (h *Hub) visibleMembersLocked(now time.Time) []Member {
	members := make([]Member, 0, len(h.members))
	for _, rec := range h.members {
		status := computeStatus(rec, now, h.cfg)
		if status == StatusOffline {
			continue
		}
		m := cloneMember(rec.member)
		m.Status = status
		members = append(members, m)
	}
	sortMembers(members)
	return members
}

func buildSnapshotFromBase(base []Member, maxSnapshotMembers int, sub *subscriber) Snapshot {
	members := make([]Member, 0, len(base))
	presence := make([]PresenceEntry, 0, len(base))
	for _, m := range base {
		if sub != nil && !sub.filterMember(m) {
			continue
		}
		members = append(members, cloneMember(m))
		presence = append(presence, PresenceEntry{
			ID:       m.ID,
			IsMobile: m.IsMobile,
			Status:   m.Status,
		})
	}
	slices.SortFunc(presence, func(a, b PresenceEntry) int {
		return cmp.Compare(a.ID, b.ID)
	})
	if maxSnapshotMembers > 0 && len(members) > maxSnapshotMembers {
		members = members[:maxSnapshotMembers]
	}
	return Snapshot{
		Members:  members,
		Presence: presence,
		Count:    len(presence),
	}
}

func filterMemberSlice(base []Member, sub *subscriber) []Member {
	out := make([]Member, 0, len(base))
	for _, m := range base {
		if sub != nil && !sub.filterMember(m) {
			continue
		}
		out = append(out, cloneMember(m))
	}
	return out
}

func (h *Hub) channelMembersLocked(channelID string, now time.Time, sub *subscriber) []Member {
	roster, ok := h.channelMembers[channelID]
	if !ok {
		return []Member{}
	}
	out := make([]Member, 0, len(roster))
	for _, rec := range roster {
		status := computeStatus(rec, now, h.cfg)
		if status == StatusOffline {
			continue
		}
		m := cloneMember(rec.member)
		m.Status = status
		if sub != nil && !sub.filterMember(m) {
			continue
		}
		out = append(out, m)
	}
	sortMembers(out)
	return out
}

func (h *Hub) typingInLocked(channelID string, now time.Time) []TypingEntry {
	entries, ok := h.typing[channelID]
	if !ok {
		return []TypingEntry{}
	}
	out := make([]TypingEntry, 0, len(entries))
	for _, entry := range entries {
		if now.Before(entry.ExpiresAt) {
			out = append(out, entry)
		}
	}
	slices.SortFunc(out, func(a, b TypingEntry) int {
		if c := a.TypingAt.Compare(b.TypingAt); c != 0 {
			return c
		}
		return cmp.Compare(a.UserID, b.UserID)
	})
	return out
}

func fanoutPresence(base []Member, maxSnapshotMembers int, subs []*subscriber) {
	if len(subs) == 0 {
		return
	}
	var unfilteredPresence []PresenceEntry
	for _, sub := range subs {
		if sub.opts.channelOnly {
			continue
		}
		var snap Snapshot
		if len(sub.opts.excludeUsers) == 0 && sub.opts.memberFilter == nil {
			if unfilteredPresence == nil {
				unfilteredPresence = make([]PresenceEntry, len(base))
				for i, m := range base {
					unfilteredPresence[i] = PresenceEntry{
						ID:       m.ID,
						IsMobile: m.IsMobile,
						Status:   m.Status,
					}
				}
				slices.SortFunc(unfilteredPresence, func(a, b PresenceEntry) int {
					return cmp.Compare(a.ID, b.ID)
				})
			}
			nMembers := len(base)
			if maxSnapshotMembers > 0 && nMembers > maxSnapshotMembers {
				nMembers = maxSnapshotMembers
			}
			members := make([]Member, nMembers)
			for i := 0; i < nMembers; i++ {
				members[i] = cloneMember(base[i])
			}
			snap = Snapshot{
				Members:  members,
				Presence: slices.Clone(unfilteredPresence),
				Count:    len(unfilteredPresence),
			}
		} else {
			snap = buildSnapshotFromBase(base, maxSnapshotMembers, sub)
		}
		snapCopy := snap
		sub.send(Event{
			Type:     EventPresence,
			Snapshot: &snapCopy,
		})
	}
}

func fanoutChannelPresence(channelID string, base []Member, subs []*subscriber) {
	if len(subs) == 0 {
		return
	}
	for _, sub := range subs {
		if !sub.wantsChannel(channelID) {
			continue
		}
		members := filterMemberSlice(base, sub)
		sub.send(Event{
			Type:      EventChannelPresence,
			ChannelID: channelID,
			ChannelSnapshot: &ChannelSnapshot{
				ChannelID: channelID,
				Members:   members,
				Count:     len(members),
			},
		})
	}
}

func fanoutTyping(channelID string, base []TypingEntry, subs []*subscriber) {
	if len(subs) == 0 {
		return
	}
	for _, sub := range subs {
		if !sub.wantsChannel(channelID) {
			continue
		}
		filtered := sub.filterTyping(base)
		sub.send(Event{
			Type:      EventTyping,
			ChannelID: channelID,
			Typing: &TypingUpdate{
				ChannelID: channelID,
				Typing:    filtered,
			},
		})
	}
}

func computeStatus(rec *memberRecord, at time.Time, cfg Config) Status {
	age := at.Sub(rec.member.LastSeenAt)
	if age < 0 {
		age = 0
	}
	if age >= cfg.VisibleWindow() {
		return StatusOffline
	}
	if rec.forcedAway || age >= cfg.OnlineWindow {
		return StatusAway
	}
	return StatusOnline
}

func cloneMember(m Member) Member {
	if m.Meta != nil {
		m.Meta = cloneMetaMap(m.Meta, nil)
	}
	return m
}

func cloneMetaMap(src map[string]any, seen map[uintptr]any) map[string]any {
	if src == nil {
		return nil
	}
	rv := reflect.ValueOf(src)
	ptr := rv.Pointer()
	if seen == nil {
		seen = make(map[uintptr]any)
	} else if existing, ok := seen[ptr]; ok {
		if cm, ok := existing.(map[string]any); ok {
			return cm
		}
	}
	dst := make(map[string]any, len(src))
	seen[ptr] = dst
	for k, v := range src {
		dst[k] = cloneMetaValue(v, seen)
	}
	return dst
}

func cloneMetaValue(v any, seen map[uintptr]any) any {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case string, bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64, time.Time:
		return x
	case map[string]any:
		return cloneMetaMap(x, seen)
	case []string:
		return slices.Clone(x)
	case []any:
		if x == nil {
			return nil
		}
		rv := reflect.ValueOf(x)
		ptr := rv.Pointer()
		if ptr != 0 && len(x) > 0 {
			if existing, ok := seen[ptr]; ok {
				return existing
			}
		}
		out := make([]any, len(x))
		if ptr != 0 && len(x) > 0 {
			seen[ptr] = out
		}
		for i, elem := range x {
			out[i] = cloneMetaValue(elem, seen)
		}
		return out
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice:
		if rv.IsNil() {
			return v
		}
		ptr := rv.Pointer()
		if ptr != 0 && rv.Len() > 0 {
			if existing, ok := seen[ptr]; ok {
				return existing
			}
		}
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		if ptr != 0 && rv.Len() > 0 {
			seen[ptr] = cp.Interface()
		}
		for i := 0; i < rv.Len(); i++ {
			elem := rv.Index(i)
			cloned := cloneMetaValue(elem.Interface(), seen)
			if cloned != nil {
				cv := reflect.ValueOf(cloned)
				if cv.Type().AssignableTo(rv.Type().Elem()) {
					cp.Index(i).Set(cv)
					continue
				}
			}
			cp.Index(i).Set(elem)
		}
		return cp.Interface()
	case reflect.Map:
		if rv.IsNil() {
			return v
		}
		ptr := rv.Pointer()
		if ptr != 0 {
			if existing, ok := seen[ptr]; ok {
				return existing
			}
		}
		cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		if ptr != 0 {
			seen[ptr] = cp.Interface()
		}
		iter := rv.MapRange()
		for iter.Next() {
			val := iter.Value()
			cloned := cloneMetaValue(val.Interface(), seen)
			if cloned != nil {
				cv := reflect.ValueOf(cloned)
				if cv.Type().AssignableTo(rv.Type().Elem()) {
					cp.SetMapIndex(iter.Key(), cv)
					continue
				}
			}
			cp.SetMapIndex(iter.Key(), val)
		}
		return cp.Interface()
	default:
		return v
	}
}

func sortMembers(members []Member) {
	slices.SortFunc(members, func(a, b Member) int {
		if c := cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
}

func sameVisibleMember(a, b Member) bool {
	if a.ID != b.ID ||
		a.Status != b.Status ||
		a.IsMobile != b.IsMobile ||
		a.Name != b.Name ||
		a.Username != b.Username ||
		a.Image != b.Image ||
		a.AvatarImageURL != b.AvatarImageURL ||
		a.GravatarURL != b.GravatarURL {
		return false
	}
	if len(a.Meta) == 0 && len(b.Meta) == 0 {
		return true
	}
	return reflect.DeepEqual(a.Meta, b.Meta)
}
