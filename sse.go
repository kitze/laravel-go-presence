package presence

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.laravel.com/web"
)

const (
	maxStreamQueryChannels = 64
	maxStreamExcludeUsers  = 256
)

func setSSEWriteDeadline(rc *http.ResponseController, timeout time.Duration) error {
	if timeout <= 0 {
		return nil
	}
	if err := rc.SetWriteDeadline(time.Now().Add(timeout)); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return err
	}
	return nil
}

func clearSSEWriteDeadline(rc *http.ResponseController, timeout time.Duration) {
	if timeout <= 0 {
		return
	}
	_ = rc.SetWriteDeadline(time.Time{})
}

// ServeSSE serves a standard net/http Server-Sent Events stream for presence
// and typing updates. It sets SSE headers, flushes an initial snapshot (unless
// disabled via [WithInitialSnapshot]), sends periodic keepalive comments, and
// exits cleanly on client disconnect or [Hub.Close].
func (h *Hub) ServeSSE(w http.ResponseWriter, r *http.Request, opts ...SubscribeOption) {
	sub, initial := h.subscribeWithInitial(opts...)
	defer sub.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	writeTimeout := sub.sub.opts.writeTimeout
	rc := http.NewResponseController(w)
	if err := setSSEWriteDeadline(rc, writeTimeout); err != nil {
		return
	}
	if err := rc.Flush(); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return
	}
	clearSSEWriteDeadline(rc, writeTimeout)

	onSSEError := h.Config().OnSSEError
	for _, ev := range initial {
		if err := writeSSEEvent(w, rc, ev, sub.sub.opts.rawMessageEvent, writeTimeout); err != nil {
			if onSSEError != nil {
				onSSEError(err)
			}
			return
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
			if err := writeSSEEvent(w, rc, ev, sub.sub.opts.rawMessageEvent, writeTimeout); err != nil {
				if onSSEError != nil {
					onSSEError(err)
				}
				return
			}
		case <-ticker.C:
			if err := setSSEWriteDeadline(rc, writeTimeout); err != nil {
				return
			}
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil && !errors.Is(err, errors.ErrUnsupported) {
				return
			}
			clearSSEWriteDeadline(rc, writeTimeout)
		}
	}
}

// Stream is a Laravel handler returning an SSE [*web.Response] for presence
// and typing updates. It honors optional query parameters:
//   - channel: one or more channel IDs to watch (e.g. ?channel=dm-1&channel=room-2)
//   - channelOnly: "true" or "1" to suppress global presence snapshots
//   - exclude: comma-separated user IDs to omit from snapshots and typing updates
func (h *Hub) Stream(r *web.Request) *web.Response {
	cfg := h.Config()
	var opts []SubscribeOption
	q := r.URL.Query()
	seenChannels := make(map[string]struct{})
	var requestedChannels []string
	for _, ch := range q["channel"] {
		if ch == "" {
			continue
		}
		if _, dup := seenChannels[ch]; dup {
			continue
		}
		if len(requestedChannels) >= maxStreamQueryChannels {
			return web.JSON(map[string]string{
				"error": "too many channel parameters",
			}).WithStatus(http.StatusBadRequest)
		}
		seenChannels[ch] = struct{}{}
		requestedChannels = append(requestedChannels, ch)
	}
	for _, ch := range requestedChannels {
		if cfg.AuthorizeChannel != nil && !cfg.AuthorizeChannel(r, ch) {
			return web.JSON(map[string]string{
				"error": "forbidden channel",
			}).WithStatus(http.StatusForbidden)
		}
		opts = append(opts, WithChannel(ch))
	}
	if v := strings.ToLower(q.Get("channelOnly")); v == "true" || v == "1" {
		opts = append(opts, func(o *subscribeOptions) {
			o.channelOnly = true
		})
	}
	if raw := q.Get("exclude"); raw != "" {
		var ids []string
		for part := range strings.SplitSeq(raw, ",") {
			if id := strings.TrimSpace(part); id != "" {
				if len(ids) >= maxStreamExcludeUsers {
					break
				}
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
	o := defaultSubscribeOptions(cfg)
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
			sub, initial := h.subscribeWithInitial(opts...)
			defer sub.Close()

			for _, ev := range initial {
				if err := send(toWebEvent(ev)); err != nil {
					return err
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

func writeSSEEvent(w http.ResponseWriter, rc *http.ResponseController, ev Event, rawMessage bool, writeTimeout time.Duration) error {
	data, err := json.Marshal(eventPayload(ev))
	if err != nil {
		return err
	}
	if err := setSSEWriteDeadline(rc, writeTimeout); err != nil {
		return err
	}
	defer clearSSEWriteDeadline(rc, writeTimeout)
	if rawMessage && ev.Type == EventPresence {
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data); err != nil {
			return err
		}
	}
	if err := rc.Flush(); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return err
	}
	return nil
}
