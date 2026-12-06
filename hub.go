package presence

import (
	"cmp"
	"maps"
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
	initialSnapshot bool
	rawMessageEvent bool
}

func defaultSubscribeOptions(hubKeepAlive time.Duration) subscribeOptions {
	return subscribeOptions{
		keepAlive:       hubKeepAlive,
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

func (s *subscriber) send(ev Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	select {
	case s.ch <- ev:
	default:
		// Drop oldest buffered event to prevent slow consumers from stalling fanout.
		select {
		case <-s.ch:
		default:
		}
		select {
		case s.ch <- ev:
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
	if len(s.opts.channels) == 0 {
		return !s.opts.channelOnly
	}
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
		return entries
	}
	out := make([]TypingEntry, 0, len(entries))
	for _, entry := range entries {
		if _, excluded := s.opts.excludeUsers[entry.UserID]; !excluded {
			out = append(out, entry)
		}
	}
	return out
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

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return StatusOffline
	}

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
		if existed {
			h.broadcastPresenceLocked(now)
		}
		h.mu.Unlock()
		return StatusOffline
	}
	rec.member.Status = status

	prev, existed := h.members[member.ID]
	changed := !existed || !sameVisibleMember(prev.member, rec.member)
	h.members[member.ID] = rec
	if changed {
		h.broadcastPresenceLocked(now)
	}
	h.mu.Unlock()
	return status
}

// Leave removes a member from global presence, all channel presence rosters,
// and any active typing indicators, broadcasting updates to subscribers.
func (h *Hub) Leave(userID string) {
	if userID == "" {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}

	now := h.nowLocked()
	if _, existed := h.members[userID]; existed {
		delete(h.members, userID)
		h.broadcastPresenceLocked(now)
	}

	for channelID, roster := range h.channelMembers {
		if _, existed := roster[userID]; existed {
			delete(roster, userID)
			if len(roster) == 0 {
				delete(h.channelMembers, channelID)
			}
			h.broadcastChannelPresenceLocked(channelID, now)
		}
	}

	for channelID, entries := range h.typing {
		if _, existed := entries[userID]; existed {
			delete(entries, userID)
			if len(entries) == 0 {
				delete(h.typing, channelID)
			}
			h.broadcastTypingLocked(channelID, now)
		}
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

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return StatusOffline
	}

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
		if roster, ok := h.channelMembers[channelID]; ok {
			if _, existed := roster[member.ID]; existed {
				delete(roster, member.ID)
				if len(roster) == 0 {
					delete(h.channelMembers, channelID)
				}
				h.broadcastChannelPresenceLocked(channelID, now)
			}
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
	if changed {
		h.broadcastChannelPresenceLocked(channelID, now)
	}
	return status
}

// LeaveChannel removes a member from a specific channel's presence roster.
func (h *Hub) LeaveChannel(channelID, userID string) {
	if channelID == "" || userID == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	roster, ok := h.channelMembers[channelID]
	if !ok {
		return
	}
	if _, existed := roster[userID]; !existed {
		return
	}
	delete(roster, userID)
	if len(roster) == 0 {
		delete(h.channelMembers, channelID)
	}
	h.broadcastChannelPresenceLocked(channelID, h.nowLocked())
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
	defer h.mu.RUnlock()
	o := defaultSubscribeOptions(h.cfg.KeepAlive)
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	sub := &subscriber{opts: o}
	return h.buildSnapshotLocked(h.nowLocked(), sub)
}

// SetTyping marks userID as actively typing in channelID for ttl (or
// Config.TypingTTL when ttl <= 0) and broadcasts a typing update to matching
// subscribers.
func (h *Hub) SetTyping(channelID, userID, userName string, ttl time.Duration) {
	if channelID == "" || userID == "" {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}

	now := h.nowLocked()
	if ttl <= 0 {
		ttl = h.cfg.TypingTTL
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
	h.broadcastTypingLocked(channelID, now)
}

// ClearTyping removes userID's typing indicator in channelID and broadcasts an
// update if the user was typing.
func (h *Hub) ClearTyping(channelID, userID string) {
	if channelID == "" || userID == "" {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}

	entries, ok := h.typing[channelID]
	if !ok {
		return
	}
	if _, existed := entries[userID]; !existed {
		return
	}
	delete(entries, userID)
	if len(entries) == 0 {
		delete(h.typing, channelID)
	}
	h.broadcastTypingLocked(channelID, h.nowLocked())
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
	h.mu.Lock()
	o := defaultSubscribeOptions(h.cfg.KeepAlive)
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	sub := &subscriber{
		opts: o,
		ch:   make(chan Event, h.cfg.SubscriberBuffer),
	}
	if h.closed {
		sub.close()
		h.mu.Unlock()
		return &Subscription{sub: sub, cancel: func() {}}
	}
	h.nextSubID++
	sub.id = h.nextSubID
	h.subscribers[sub.id] = sub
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
	return &Subscription{sub: sub, cancel: cancel}
}

// EvictNow sweeps expired global members, channel members, and typing
// indicators, transitioning online members to away when OnlineWindow elapses
// and removing offline/expired entries, broadcasting changes to subscribers.
func (h *Hub) EvictNow() (evictedMembers, evictedTyping int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return 0, 0
	}

	now := h.nowLocked()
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
	if presenceChanged {
		h.broadcastPresenceLocked(now)
	}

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
		if chChanged {
			h.broadcastChannelPresenceLocked(channelID, now)
		}
	}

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
		if typingChanged {
			h.broadcastTypingLocked(channelID, now)
		}
	}

	return evictedMembers, evictedTyping
}

func (h *Hub) buildSnapshotLocked(now time.Time, sub *subscriber) Snapshot {
	members := make([]Member, 0, len(h.members))
	presence := make([]PresenceEntry, 0, len(h.members))
	for _, rec := range h.members {
		status := computeStatus(rec, now, h.cfg)
		if status == StatusOffline {
			continue
		}
		m := cloneMember(rec.member)
		m.Status = status
		if sub != nil && !sub.filterMember(m) {
			continue
		}
		members = append(members, m)
		presence = append(presence, PresenceEntry{
			ID:       m.ID,
			IsMobile: m.IsMobile,
			Status:   status,
		})
	}
	sortMembers(members)
	slices.SortFunc(presence, func(a, b PresenceEntry) int {
		return cmp.Compare(a.ID, b.ID)
	})
	if h.cfg.MaxSnapshotMembers > 0 && len(members) > h.cfg.MaxSnapshotMembers {
		members = members[:h.cfg.MaxSnapshotMembers]
	}
	return Snapshot{
		Members:  members,
		Presence: presence,
		Count:    len(presence),
	}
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

func (h *Hub) broadcastPresenceLocked(now time.Time) {
	if len(h.subscribers) == 0 {
		return
	}
	var unfiltered *Snapshot
	for _, sub := range h.subscribers {
		if sub.opts.channelOnly {
			continue
		}
		var snap Snapshot
		if len(sub.opts.excludeUsers) == 0 && sub.opts.memberFilter == nil {
			if unfiltered == nil {
				s := h.buildSnapshotLocked(now, nil)
				unfiltered = &s
			}
			snap = *unfiltered
		} else {
			snap = h.buildSnapshotLocked(now, sub)
		}
		snapCopy := snap
		sub.send(Event{
			Type:     EventPresence,
			Snapshot: &snapCopy,
		})
	}
}

func (h *Hub) broadcastChannelPresenceLocked(channelID string, now time.Time) {
	if len(h.subscribers) == 0 {
		return
	}
	for _, sub := range h.subscribers {
		if !sub.wantsChannel(channelID) {
			continue
		}
		members := h.channelMembersLocked(channelID, now, sub)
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

func (h *Hub) broadcastTypingLocked(channelID string, now time.Time) {
	if len(h.subscribers) == 0 {
		return
	}
	base := h.typingInLocked(channelID, now)
	for _, sub := range h.subscribers {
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
		m.Meta = maps.Clone(m.Meta)
	}
	return m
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
