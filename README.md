# laravel-go-presence

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-presence.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-presence)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Goroutine-native SSE presence and typing indicator hub for Laravel for Go: online/away/offline windows, channel/DM typing, and automatic TTL eviction.

Built for [Laravel for Go (`go.laravel.com`)](https://go.laravel.com).

## Installation

```bash
go get github.com/kitze/laravel-go-presence
```

## Key Features

- Goroutine-native real-time presence hub tracking `online`, `away`, and `offline` states with configurable heartbeat windows.
- Channel and DM typing indicator fanout with automatic 7-second TTL eviction.
- Zero-dependency Server-Sent Events (`ServeSSE` and Laravel streaming) with keep-alive heartbeats and snapshots.
- Works standalone (`presence.New()`) or registered as a `laravel.Package` accessed via `presence.From(r)`.

## Quick Start

Register the package in your Laravel for Go `bootstrap/app.go`:

```go
package bootstrap

import (
	"github.com/kitze/laravel-go-presence"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			presence.New(),
		},
	}
}

// Retrieve inside any handler:
// hub := presence.From(r)
```

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
```

## License

MIT — see [LICENSE](LICENSE).
