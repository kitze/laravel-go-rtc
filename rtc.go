// Package rtc provides a room-scoped WebRTC signaling relay (bounded ring
// buffer, monotonic sequence IDs, SSE fanout, participant heartbeats) and a
// Cloudflare Calls TURN ephemeral ICE credential issuer with public STUN
// fallback.
//
// It works both as standalone Go components ([NewRelay], [NewTURNClient]) and
// as an idiomatic [laravel.Package] installed via [New] and retrieved with [From].
package rtc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// Config combines [RelayConfig], [TURNConfig], and Laravel routing options.
type Config struct {
	Relay RelayConfig
	TURN  TURNConfig

	// RoutePrefix, when non-empty during Register, mounts GET <RoutePrefix>/ice-servers
	// and GET <RoutePrefix>/rooms/{room}/stream on the Laravel API router.
	// Empty leaves route mounting to the application. RTC_ROUTE_PREFIX sets it.
	RoutePrefix string

	// AuthorizeStream, when set, is called by Service.StreamSignals to authenticate
	// and authorize access to roomID. It must return the authoritative recipient
	// userID (ignoring any spoofed ?userId= query parameter) or an error.
	// When nil, StreamSignals fails closed (403) unless AllowUnauthenticatedStream is true.
	AuthorizeStream func(r *web.Request, roomID, requestedUserID string) (string, error)

	// AllowUnauthenticatedStream opts in to allowing Service.StreamSignals when
	// AuthorizeStream is nil (default false — fails closed with 403).
	AllowUnauthenticatedStream bool

	// AuthorizeICEServers, when set, is called by Service.ICEServersHandler before
	// issuing TURN/ICE credentials; returning a non-nil error responds with 403.
	// When nil, ICEServersHandler fails closed (403) unless AllowUnauthenticatedICEServers is true.
	AuthorizeICEServers func(r *web.Request) error

	// AllowUnauthenticatedICEServers opts in to allowing Service.ICEServersHandler
	// when AuthorizeICEServers is nil (default false — fails closed with 403).
	AllowUnauthenticatedICEServers bool
}

// DefaultConfig returns a [Config] with production defaults.
func DefaultConfig() Config {
	return Config{
		Relay: DefaultRelayConfig(),
		TURN:  DefaultTURNConfig(),
	}
}

func (c Config) validate() error {
	if err := c.Relay.validate(); err != nil {
		return err
	}
	if err := c.TURN.validate(); err != nil {
		return err
	}
	return nil
}

// Service bundles a signaling [Relay] and a [TURNClient] and implements
// [laravel.Package].
type Service struct {
	// Relay handles room-scoped WebRTC signaling and participant heartbeats.
	Relay *Relay
	// TURN issues ephemeral Cloudflare Calls TURN credentials with STUN fallback.
	TURN *TURNClient

	configure []func(*Config)
	mu        sync.RWMutex
	cfg       Config
}

// New creates an RTC [Service] (initializing both [Relay] and [TURNClient])
// with [DefaultConfig] modified by configure functions. Call [Service.Close]
// when shutting down to stop the relay's background eviction goroutine.
func New(configure ...func(*Config)) *Service {
	cfg := applyConfig(DefaultConfig(), configure)
	return &Service{
		Relay:     NewRelay(func(rc *RelayConfig) { *rc = cfg.Relay }),
		TURN:      NewTURNClient(cfg.TURN),
		configure: append([]func(*Config){}, configure...),
		cfg:       cfg,
	}
}

func applyConfig(base Config, configure []func(*Config)) Config {
	cfg := base
	for _, fn := range configure {
		if fn != nil {
			fn(&cfg)
		}
	}
	cfg.Relay = normalizeRelayConfig(cfg.Relay)
	cfg.TURN = normalizeTURNConfig(cfg.TURN)
	return cfg
}

// Register installs the RTC [Service] in a Laravel application accessible via
// [From]. It reads CLOUDFLARE_TURN_* and RTC_* environment variables before
// applying any configure functions passed to [New].
//
// Register is safe to call multiple times on the same Service.
func (s *Service) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := DefaultConfig()

	cfg.TURN.TokenID = env.String("CLOUDFLARE_TURN_TOKEN_ID", cfg.TURN.TokenID)
	cfg.TURN.APIToken = env.String("CLOUDFLARE_TURN_API_TOKEN", cfg.TURN.APIToken)
	cfg.TURN.BaseURL = env.String("CLOUDFLARE_TURN_BASE_URL", cfg.TURN.BaseURL)
	cfg.TURN.TTLSeconds = env.Int("CLOUDFLARE_TURN_TTL", cfg.TURN.TTLSeconds)
	cfg.TURN.CacheTTL = parseDurationEnv(env, "CLOUDFLARE_TURN_CACHE_TTL", cfg.TURN.CacheTTL)
	cfg.TURN.FallbackOnError = env.Bool("CLOUDFLARE_TURN_FALLBACK_ON_ERROR", cfg.TURN.FallbackOnError)

	cfg.Relay.MaxSignalsPerRoom = env.Int("RTC_MAX_SIGNALS_PER_ROOM", cfg.Relay.MaxSignalsPerRoom)
	cfg.Relay.MaxRooms = env.Int("RTC_MAX_ROOMS", cfg.Relay.MaxRooms)
	cfg.Relay.MaxParticipantsPerRoom = env.Int("RTC_MAX_PARTICIPANTS_PER_ROOM", cfg.Relay.MaxParticipantsPerRoom)
	cfg.Relay.SignalTTL = parseDurationEnv(env, "RTC_SIGNAL_TTL", cfg.Relay.SignalTTL)
	cfg.Relay.ParticipantTTL = parseDurationEnv(env, "RTC_PARTICIPANT_TTL", cfg.Relay.ParticipantTTL)
	cfg.Relay.EvictInterval = parseDurationEnv(env, "RTC_EVICT_INTERVAL", cfg.Relay.EvictInterval)
	cfg.Relay.KeepAlive = parseDurationEnv(env, "RTC_KEEPALIVE", cfg.Relay.KeepAlive)
	cfg.RoutePrefix = env.String("RTC_ROUTE_PREFIX", cfg.RoutePrefix)

	cfg = applyConfig(cfg, s.configure)
	if err := cfg.validate(); err != nil {
		return err
	}

	s.mu.Lock()
	s.cfg = cfg
	s.mu.Unlock()

	s.Relay.reconfigure(cfg.Relay)
	s.TURN.Reconfigure(cfg.TURN)

	app.Services(s)

	if cfg.RoutePrefix != "" {
		prefix := cfg.RoutePrefix
		app.API(func(route *routing.Router, _ *config.Config) {
			route.Prefix(prefix).Name("rtc.").Group(func(r *routing.Router) {
				r.Get("/ice-servers", s.ICEServersHandler).Name("ice-servers")
				r.Get("/rooms/{room}/stream", s.StreamSignals).Name("rooms.stream").Timeout(0)
			})
		})
	}

	return nil
}

// From returns the RTC [Service] registered in ctx's Laravel application.
func From(ctx context.Context) *Service {
	return laravel.ServicesOf[*Service](ctx)
}

// Config returns a copy of the service's active configuration.
func (s *Service) Config() Config {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cfg := s.cfg
	cfg.TURN.FallbackServers = cloneICEServers(cfg.TURN.FallbackServers)
	return cfg
}

// Close shuts down the underlying signaling [Relay] and its background goroutines.
func (s *Service) Close() error {
	if s.Relay != nil {
		return s.Relay.Close()
	}
	return nil
}

// ICEServersHandler is a Laravel handler answering GET requests with ephemeral
// Cloudflare TURN credentials (or fallback public STUN servers when unconfigured).
// Fails closed with 403 when AuthorizeICEServers is nil unless AllowUnauthenticatedICEServers is true.
func (s *Service) ICEServersHandler(r *web.Request) *web.Response {
	cfg := s.Config()
	if cfg.AuthorizeICEServers != nil {
		if err := cfg.AuthorizeICEServers(r); err != nil {
			return web.JSON(map[string]string{
				"error": "forbidden",
			}).WithStatus(http.StatusForbidden)
		}
	} else if !cfg.AllowUnauthenticatedICEServers {
		return web.JSON(map[string]string{
			"error": "forbidden",
		}).WithStatus(http.StatusForbidden)
	}
	ctx := context.Background()
	if r != nil && r.Request != nil {
		ctx = r.Context()
	}
	res, err := s.TURN.GenerateICEServers(ctx)
	if err != nil {
		return web.Fail(err)
	}
	return web.JSON(res).WithHeader("Cache-Control", "private, no-store")
}

// StreamSignals is a Laravel SSE handler streaming signaling messages for a room.
// It resolves roomID from the `{room}` path parameter (or `?room=`), recipient
// userID from `Config.AuthorizeStream`, and cursor from `?afterSeq=` or `Last-Event-ID`.
// Fails closed with 403 when `Config.AuthorizeStream` is nil unless
// `Config.AllowUnauthenticatedStream` is explicitly set to true.
func (s *Service) StreamSignals(r *web.Request) *web.Response {
	cfg := s.Config()
	roomID := strings.TrimSpace(r.PathValue("room"))
	if roomID == "" {
		roomID = strings.TrimSpace(r.URL.Query().Get("room"))
	}
	userID := strings.TrimSpace(r.URL.Query().Get("userId"))
	if cfg.AuthorizeStream != nil {
		if roomID == "" {
			return web.JSON(map[string]string{
				"error": "room is required",
			}).WithStatus(http.StatusBadRequest)
		}
		resolvedUID, err := cfg.AuthorizeStream(r, roomID, userID)
		resolvedUID = strings.TrimSpace(resolvedUID)
		if err != nil || resolvedUID == "" {
			return web.JSON(map[string]string{
				"error": "forbidden",
			}).WithStatus(http.StatusForbidden)
		}
		userID = resolvedUID
	} else {
		if !cfg.AllowUnauthenticatedStream {
			return web.JSON(map[string]string{
				"error": "forbidden",
			}).WithStatus(http.StatusForbidden)
		}
		if roomID == "" || userID == "" {
			return web.JSON(map[string]string{
				"error": "room and userId are required",
			}).WithStatus(http.StatusBadRequest)
		}
	}
	afterSeq := parseAfterSeq(r.URL.Query().Get("afterSeq"), r.Header.Get("Last-Event-ID"))
	return s.Relay.Stream(r, roomID, userID, afterSeq)
}

func parseAfterSeq(queryVal, lastEventID string) uint64 {
	if n, ok := parseSeqValue(lastEventID); ok {
		return n
	}
	if n, ok := parseSeqValue(queryVal); ok {
		return n
	}
	return 0
}

func parseSeqValue(raw string) (uint64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

func parseDurationEnv(env *config.Env, key string, fallback time.Duration) time.Duration {
	return env.Value(key, fallback, func(raw string) (time.Duration, error) {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return 0, fmt.Errorf("isn't a valid Go duration (e.g. 30s, 2h)")
		}
		return d, nil
	})
}

// Sentinel errors returned by [Relay] and [TURNClient].
var (
	ErrRoomRequired        = errors.New("rtc: room ID is required")
	ErrUserRequired        = errors.New("rtc: sender user ID is required")
	ErrSelfSignal          = errors.New("rtc: cannot signal yourself")
	ErrInvalidSignalKind   = errors.New("rtc: unsupported signal kind")
	ErrInvalidPayload      = errors.New("rtc: signal payload must be valid JSON")
	ErrSignalExpired       = errors.New("rtc: signal timestamp is older than SignalTTL")
	ErrRelayClosed         = errors.New("rtc: signaling relay is closed")
	ErrPayloadTooLarge     = errors.New("rtc: signal payload exceeds maximum allowed size")
	ErrLimitExceeded       = errors.New("rtc: relay resource limit exceeded")
	ErrTURNResponseExpired = errors.New("rtc: cloudflare turn response already expired")
)
