# laravel-go-rtc

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-rtc.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-rtc)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

WebRTC room signaling ring-buffer relay (SSE fanout, polling, heartbeats) and Cloudflare Calls TURN ephemeral ICE credential issuer for Laravel for Go.

Built for [Laravel for Go (`go.laravel.com`)](https://go.laravel.com).

## Installation

```bash
go get github.com/kitze/laravel-go-rtc
```

## Key Features

- Room-scoped WebRTC signaling relay with bounded ring buffer, monotonic sequence IDs, `SendSignal`, `PollSignals`, and SSE `Subscribe`.
- Participant heartbeat tracking and automatic stale-peer cleanup.
- Cloudflare Calls TURN ephemeral ICE credential issuer with automatic public STUN fallback.
- Optional route auto-mounting (`RoutePrefix`) for `/ice-servers` and `/rooms/{room}/stream`.

## Quick Start

Register the package in your Laravel for Go `bootstrap/app.go`:

```go
package bootstrap

import (
	"github.com/kitze/laravel-go-rtc"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			rtc.New(func(c *rtc.Config) {
				c.RoutePrefix = "/rtc"
			}),
		},
	}
}

// Retrieve inside any handler:
// svc := rtc.From(r)
```

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
```

## License

MIT — see [LICENSE](LICENSE).
