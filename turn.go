package rtc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Default Cloudflare Calls TURN API settings.
const (
	DefaultCloudflareTURNBaseURL = "https://rtc.live.cloudflare.com"
	DefaultTURNCredentialTTL     = 3600 // 1 hour in seconds
	DefaultTURNMaxCacheTTL       = 5 * time.Minute
	DefaultTURNHTTPTimeout       = 10 * time.Second
)

// ICEServer matches the browser WebRTC RTCIceServer JSON shape.
// UnmarshalJSON accepts "urls" as either a single string or a string array.
type ICEServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username,omitempty"`
	Credential string   `json:"credential,omitempty"`
}

// UnmarshalJSON decodes an RTCIceServer where "urls" may be a string or []string.
func (s *ICEServer) UnmarshalJSON(data []byte) error {
	var raw struct {
		URLs       json.RawMessage `json:"urls"`
		Username   string          `json:"username"`
		Credential string          `json:"credential"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var urls []string
	if len(raw.URLs) > 0 && string(raw.URLs) != "null" {
		if err := json.Unmarshal(raw.URLs, &urls); err != nil {
			var single string
			if err2 := json.Unmarshal(raw.URLs, &single); err2 != nil {
				return fmt.Errorf("rtc: invalid iceServer urls: %w", err)
			}
			if single != "" {
				urls = []string{single}
			}
		}
	}
	s.URLs = urls
	s.Username = raw.Username
	s.Credential = raw.Credential
	return nil
}

// ICEServersResponse is returned by [TURNClient.GenerateICEServers] and
// [Service.ICEServersHandler].
type ICEServersResponse struct {
	ICEServers []ICEServer `json:"iceServers"`
	TTLSeconds int         `json:"ttlSeconds"`
	Source     string      `json:"source"` // "cloudflare" or "fallback"
	ExpiresAt  *time.Time  `json:"expiresAt,omitempty"`
}

// DefaultFallbackICEServers returns public Cloudflare + Google STUN servers
// used when Cloudflare TURN credentials are not configured (matching Tinkerer
// Club's DEFAULT_ICE_SERVERS plus stun.cloudflare.com).
func DefaultFallbackICEServers() []ICEServer {
	return []ICEServer{
		{URLs: []string{"stun:stun.cloudflare.com:3478"}},
		{URLs: []string{"stun:stun.l.google.com:19302"}},
		{URLs: []string{"stun:stun1.l.google.com:19302"}},
	}
}

// TURNConfig configures [TURNClient].
type TURNConfig struct {
	// TokenID is the Cloudflare Calls TURN key ID (CLOUDFLARE_TURN_TOKEN_ID).
	TokenID string
	// APIToken is the Cloudflare Calls TURN API token (CLOUDFLARE_TURN_API_TOKEN).
	APIToken string
	// BaseURL overrides the Cloudflare API origin (defaults to
	// https://rtc.live.cloudflare.com). Useful for httptest servers.
	BaseURL string
	// TTLSeconds is the requested ephemeral credential lifetime in seconds
	// (default 3600).
	TTLSeconds int
	// CacheTTL controls short-lived in-memory caching of issued TURN credentials.
	// Zero uses min(TTLSeconds/2, 5m); negative disables caching.
	CacheTTL time.Duration
	// FallbackServers overrides the STUN servers returned when TURN is
	// unconfigured. Defaults to [DefaultFallbackICEServers].
	FallbackServers []ICEServer
	// FallbackOnError returns fallback STUN servers instead of an error if the
	// upstream Cloudflare API call fails. Default false.
	FallbackOnError bool
	// HTTPClient optionally overrides the HTTP client used for API requests.
	HTTPClient *http.Client
	// Now optionally overrides the clock (defaults to time.Now), useful in tests.
	Now func() time.Time
}

// DefaultTURNConfig returns a [TURNConfig] with default Cloudflare TURN URL and
// public STUN fallback servers.
func DefaultTURNConfig() TURNConfig {
	return TURNConfig{
		BaseURL:         DefaultCloudflareTURNBaseURL,
		TTLSeconds:      DefaultTURNCredentialTTL,
		FallbackServers: DefaultFallbackICEServers(),
	}
}

func normalizeTURNConfig(cfg TURNConfig) TURNConfig {
	if strings.TrimSpace(cfg.BaseURL) == "" {
		cfg.BaseURL = DefaultCloudflareTURNBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.TTLSeconds == 0 {
		cfg.TTLSeconds = DefaultTURNCredentialTTL
	}
	if len(cfg.FallbackServers) == 0 {
		cfg.FallbackServers = DefaultFallbackICEServers()
	} else {
		cfg.FallbackServers = cloneICEServers(cfg.FallbackServers)
	}
	return cfg
}

func sanitizeTURNConfig(cfg TURNConfig) TURNConfig {
	cfg = normalizeTURNConfig(cfg)
	if cfg.TTLSeconds <= 0 {
		cfg.TTLSeconds = DefaultTURNCredentialTTL
	}
	return cfg
}

func (c TURNConfig) validate() error {
	if c.TTLSeconds <= 0 {
		return errors.New("rtc: TURN TTLSeconds must be positive")
	}
	return nil
}

// TURNClient issues short-lived WebRTC ICE/TURN credentials from Cloudflare
// Calls TURN API, caching credentials in memory and falling back cleanly to
// public STUN servers when unconfigured.
type TURNClient struct {
	mu         sync.Mutex
	fetchSem   chan struct{}
	cfg        TURNConfig
	httpClient *http.Client

	cacheGeneration uint64
	cached          *ICEServersResponse
	cachedTTL       int
	cachedExpiresAt time.Time
}

// NewTURNClient creates a [TURNClient] from cfg.
func NewTURNClient(cfg TURNConfig) *TURNClient {
	norm := sanitizeTURNConfig(cfg)
	client := norm.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: DefaultTURNHTTPTimeout}
	}
	return &TURNClient{
		fetchSem:   make(chan struct{}, 1),
		cfg:        norm,
		httpClient: client,
	}
}

// Reconfigure updates the client's configuration and invalidates any cached
// credentials.
func (c *TURNClient) Reconfigure(cfg TURNConfig) {
	norm := sanitizeTURNConfig(cfg)
	client := norm.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: DefaultTURNHTTPTimeout}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cfg = norm
	c.httpClient = client
	c.cacheGeneration++
	c.cached = nil
	c.cachedTTL = 0
	c.cachedExpiresAt = time.Time{}
}

// Configured reports whether both Cloudflare TURN token ID and API token are set.
func (c *TURNClient) Configured() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.TrimSpace(c.cfg.TokenID) != "" && strings.TrimSpace(c.cfg.APIToken) != ""
}

// InvalidateCache clears any cached TURN credentials.
func (c *TURNClient) InvalidateCache() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cacheGeneration++
	c.cached = nil
	c.cachedTTL = 0
	c.cachedExpiresAt = time.Time{}
}

func (c *TURNClient) cacheHitLocked(ttl int, now time.Time) (*ICEServersResponse, bool) {
	if c.cached == nil || c.cachedTTL != ttl || !now.Before(c.cachedExpiresAt) {
		return nil, false
	}
	if c.cached.ExpiresAt != nil && !now.Before(*c.cached.ExpiresAt) {
		return nil, false
	}
	return cloneICEServersResponse(c.cached), true
}

// GenerateICEServers requests ephemeral ICE servers from Cloudflare Calls TURN
// API (or returns fallback STUN servers when credentials are not configured).
// Passing an optional ttlSeconds overrides Config.TTLSeconds for this request.
func (c *TURNClient) GenerateICEServers(ctx context.Context, ttlSeconds ...int) (*ICEServersResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.fetchSem == nil {
		c.fetchSem = make(chan struct{}, 1)
	}
	sem := c.fetchSem
	cfg := c.cfg
	now := c.nowLocked()

	ttl := cfg.TTLSeconds
	if len(ttlSeconds) > 0 && ttlSeconds[0] > 0 {
		ttl = ttlSeconds[0]
	}

	if strings.TrimSpace(cfg.TokenID) == "" || strings.TrimSpace(cfg.APIToken) == "" {
		c.mu.Unlock()
		return &ICEServersResponse{
			ICEServers: cloneICEServers(cfg.FallbackServers),
			TTLSeconds: ttl,
			Source:     "fallback",
		}, nil
	}

	if res, ok := c.cacheHitLocked(ttl, now); ok {
		c.mu.Unlock()
		return res, nil
	}
	c.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Single-flight: serialize cache misses while honoring caller context cancellation.
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	// Re-check config and cache after acquiring single-flight token.
	c.mu.Lock()
	cfg = c.cfg
	httpClient := c.httpClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: DefaultTURNHTTPTimeout}
	}
	now = c.nowLocked()
	generation := c.cacheGeneration
	ttl = cfg.TTLSeconds
	if len(ttlSeconds) > 0 && ttlSeconds[0] > 0 {
		ttl = ttlSeconds[0]
	}
	if strings.TrimSpace(cfg.TokenID) == "" || strings.TrimSpace(cfg.APIToken) == "" {
		c.mu.Unlock()
		return &ICEServersResponse{
			ICEServers: cloneICEServers(cfg.FallbackServers),
			TTLSeconds: ttl,
			Source:     "fallback",
		}, nil
	}
	if res, ok := c.cacheHitLocked(ttl, now); ok {
		c.mu.Unlock()
		return res, nil
	}
	c.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	servers, err := c.fetchCloudflareTURN(ctx, httpClient, cfg, ttl)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if cfg.FallbackOnError {
			return &ICEServersResponse{
				ICEServers: cloneICEServers(cfg.FallbackServers),
				TTLSeconds: ttl,
				Source:     "fallback",
			}, nil
		}
		return nil, err
	}

	expiresAt := now.Add(time.Duration(ttl) * time.Second)
	resp := &ICEServersResponse{
		ICEServers: servers,
		TTLSeconds: ttl,
		Source:     "cloudflare",
		ExpiresAt:  &expiresAt,
	}

	cacheDur := computeCacheTTL(cfg.CacheTTL, ttl)
	c.mu.Lock()
	completedAt := c.nowLocked()
	if !completedAt.Before(expiresAt) {
		c.mu.Unlock()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if cfg.FallbackOnError {
			return &ICEServersResponse{
				ICEServers: cloneICEServers(cfg.FallbackServers),
				TTLSeconds: ttl,
				Source:     "fallback",
			}, nil
		}
		return nil, ErrTURNResponseExpired
	}
	if cacheDur > 0 && c.cacheGeneration == generation {
		cacheUntil := now.Add(cacheDur)
		if expiresAt.Before(cacheUntil) {
			cacheUntil = expiresAt
		}
		if completedAt.Before(cacheUntil) {
			c.cached = cloneICEServersResponse(resp)
			c.cachedTTL = ttl
			c.cachedExpiresAt = cacheUntil
		}
	}
	c.mu.Unlock()

	return cloneICEServersResponse(resp), nil
}

func (c *TURNClient) fetchCloudflareTURN(ctx context.Context, httpClient *http.Client, cfg TURNConfig, ttlSeconds int) ([]ICEServer, error) {
	endpoint := fmt.Sprintf(
		"%s/v1/turn/keys/%s/credentials/generate-ice-servers",
		cfg.BaseURL,
		url.PathEscape(cfg.TokenID),
	)
	reqBody, err := json.Marshal(struct {
		TTL int `json:"ttl"`
	}{TTL: ttlSeconds})
	if err != nil {
		return nil, fmt.Errorf("rtc: encode turn request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("rtc: build turn request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+cfg.APIToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	res, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("rtc: cloudflare turn request failed: %w", err)
	}
	defer res.Body.Close()

	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("rtc: read cloudflare turn response: %w", err)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("rtc: cloudflare turn API returned status %d: %s", res.StatusCode, strings.TrimSpace(string(body)))
	}

	return parseCloudflareTURNResponse(body)
}

func parseCloudflareTURNResponse(body []byte) ([]ICEServer, error) {
	var envelope struct {
		ICEServers json.RawMessage `json:"iceServers"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, fmt.Errorf("rtc: decode cloudflare turn response: %w", err)
	}
	if len(envelope.ICEServers) == 0 || string(envelope.ICEServers) == "null" {
		return nil, errors.New("rtc: cloudflare turn response missing iceServers")
	}

	var list []ICEServer
	if err := json.Unmarshal(envelope.ICEServers, &list); err == nil {
		if err := validateICEServers(list); err != nil {
			return nil, err
		}
		return list, nil
	}

	var single ICEServer
	if err := json.Unmarshal(envelope.ICEServers, &single); err == nil {
		servers := []ICEServer{single}
		if err := validateICEServers(servers); err != nil {
			return nil, err
		}
		return servers, nil
	}

	return nil, errors.New("rtc: cloudflare turn response has invalid iceServers format")
}

func validateICEServers(servers []ICEServer) error {
	if len(servers) == 0 {
		return errors.New("rtc: cloudflare turn response returned empty iceServers")
	}
	for _, server := range servers {
		if len(server.URLs) == 0 {
			return errors.New("rtc: cloudflare turn response ICE server missing urls")
		}
		for _, u := range server.URLs {
			if strings.TrimSpace(u) == "" {
				return errors.New("rtc: cloudflare turn response contains empty ICE server URL")
			}
		}
	}
	return nil
}

func computeCacheTTL(configured time.Duration, ttlSeconds int) time.Duration {
	if configured < 0 {
		return 0
	}
	maxByCred := time.Duration(ttlSeconds/2) * time.Second
	if maxByCred <= 0 {
		return 0
	}
	if configured == 0 {
		return min(maxByCred, DefaultTURNMaxCacheTTL)
	}
	return min(configured, maxByCred)
}

func (c *TURNClient) nowLocked() time.Time {
	if c.cfg.Now != nil {
		return c.cfg.Now().UTC()
	}
	return time.Now().UTC()
}

func cloneICEServers(in []ICEServer) []ICEServer {
	out := make([]ICEServer, len(in))
	for i, s := range in {
		out[i] = ICEServer{
			URLs:       slices.Clone(s.URLs),
			Username:   s.Username,
			Credential: s.Credential,
		}
	}
	return out
}

func cloneICEServersResponse(in *ICEServersResponse) *ICEServersResponse {
	if in == nil {
		return nil
	}
	cp := *in
	cp.ICEServers = cloneICEServers(in.ICEServers)
	if in.ExpiresAt != nil {
		t := *in.ExpiresAt
		cp.ExpiresAt = &t
	}
	return &cp
}
