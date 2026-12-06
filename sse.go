package presence

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.laravel.com/web"
)

// ServeSSE serves a standard net/http Server-Sent Events stream for presence
// and typing updates. It sets SSE headers, flushes an initial snapshot (unless
// disabled via [WithInitialSnapshot]), sends periodic keepalive comments, and
// exits cleanly on client disconnect or [Hub.Close].
func (h *Hub) ServeSSE(w http.ResponseWriter, r *http.Request, opts ...SubscribeOption) {
	sub := h.Subscribe(opts...)
	defer sub.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	_ = rc.Flush()

	if sub.sub.opts.initialSnapshot {
		for _, ev := range h.initialEvents(sub.sub) {
			if err := writeSSEEvent(w, rc, ev, sub.sub.opts.rawMessageEvent); err != nil {
				return
			}
		}
	}

	keepAlive := sub.sub.opts.keepAlive
	if keepAlive <= 0 {
		keepAlive = DefaultKeepAlive
	}
	ticker := time.NewTicker(keepAlive)
	defer ticker.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-sub.Events():
			if !ok {
				return
			}
			if err := writeSSEEvent(w, rc, ev, sub.sub.opts.rawMessageEvent); err != nil {
				return
			}
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

// Stream is a Laravel handler returning an SSE [*web.Response] for presence
// and typing updates. It honors optional query parameters:
//   - channel: one or more channel IDs to watch (e.g. ?channel=dm-1&channel=room-2)
//   - channelOnly: "true" or "1" to suppress global presence snapshots
//   - exclude: comma-separated user IDs to omit from snapshots and typing updates
func (h *Hub) Stream(r *web.Request) *web.Response {
	var opts []SubscribeOption
	q := r.URL.Query()
	for _, ch := range q["channel"] {
		if ch != "" {
			opts = append(opts, WithChannel(ch))
		}
	}
	if v := strings.ToLower(q.Get("channelOnly")); v == "true" || v == "1" {
		if first := q.Get("channel"); first != "" {
			opts = append(opts, WithChannelOnly(first))
		}
	}
	if raw := q.Get("exclude"); raw != "" {
		var ids []string
		for part := range strings.SplitSeq(raw, ",") {
			if id := strings.TrimSpace(part); id != "" {
				ids = append(ids, id)
			}
		}
		if len(ids) > 0 {
			opts = append(opts, WithExcludeUsers(ids...))
		}
	}
	return h.StreamWithOptions(r, opts...)
}

// StreamWithOptions returns a Laravel SSE [*web.Response] configured with
// caller-supplied [SubscribeOption] values (such as server-side blocked-user
// exclusions or authorized channel filters).
func (h *Hub) StreamWithOptions(r *web.Request, opts ...SubscribeOption) *web.Response {
	cfg := h.Config()
	o := defaultSubscribeOptions(cfg.KeepAlive)
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	keepAlive := o.keepAlive
	if keepAlive <= 0 {
		keepAlive = DefaultKeepAlive
	}

	return web.EventStream{
		KeepAlive:       keepAlive,
		WithoutEndEvent: true,
		Stream: func(send func(web.Event) error) error {
			sub := h.Subscribe(opts...)
			defer sub.Close()

			if sub.sub.opts.initialSnapshot {
				for _, ev := range h.initialEvents(sub.sub) {
					if err := send(toWebEvent(ev)); err != nil {
						return err
					}
				}
			}

			for {
				select {
				case <-r.Done():
					return nil
				case ev, ok := <-sub.Events():
					if !ok {
						return nil
					}
					if err := send(toWebEvent(ev)); err != nil {
						return err
					}
				}
			}
		},
	}.Response()
}

func (h *Hub) initialEvents(sub *subscriber) []Event {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return nil
	}

	now := h.nowLocked()
	var events []Event

	if !sub.opts.channelOnly {
		snap := h.buildSnapshotLocked(now, sub)
		events = append(events, Event{
			Type:     EventPresence,
			Snapshot: &snap,
		})
	}

	if len(sub.opts.channels) > 0 {
		channels := make([]string, 0, len(sub.opts.channels))
		for ch := range sub.opts.channels {
			channels = append(channels, ch)
		}
		slices.Sort(channels)
		for _, ch := range channels {
			if members := h.channelMembersLocked(ch, now, sub); len(members) > 0 {
				events = append(events, Event{
					Type:      EventChannelPresence,
					ChannelID: ch,
					ChannelSnapshot: &ChannelSnapshot{
						ChannelID: ch,
						Members:   members,
						Count:     len(members),
					},
				})
			}
			if typing := sub.filterTyping(h.typingInLocked(ch, now)); len(typing) > 0 {
				events = append(events, Event{
					Type:      EventTyping,
					ChannelID: ch,
					Typing: &TypingUpdate{
						ChannelID: ch,
						Typing:    typing,
					},
				})
			}
		}
	}

	return events
}

func eventPayload(ev Event) any {
	switch ev.Type {
	case EventPresence:
		return ev.Snapshot
	case EventChannelPresence:
		return ev.ChannelSnapshot
	case EventTyping:
		return ev.Typing
	default:
		return ev
	}
}

func toWebEvent(ev Event) web.Event {
	return web.Event{
		Name: string(ev.Type),
		Data: eventPayload(ev),
	}
}

func writeSSEEvent(w http.ResponseWriter, rc *http.ResponseController, ev Event, rawMessage bool) error {
	data, err := json.Marshal(eventPayload(ev))
	if err != nil {
		return err
	}
	if rawMessage && ev.Type == EventPresence {
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data); err != nil {
			return err
		}
	}
	return rc.Flush()
}
