package rtc_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/crypt"

	"github.com/kitze/laravel-go-rtc"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestEnv(extra map[string]string) *config.Env {
	vars := map[string]string{
		"APP_ENV":              string(config.Testing),
		"APP_DEBUG":            "true",
		"APP_KEY":              crypt.GenerateKey(crypt.AES256CBC),
		"BROADCAST_CONNECTION": "discard",
		"CACHE_STORE":          "memory",
		"FEATURE_STORE":        "memory",
		"MAIL_MAILER":          "log",
		"OTEL_SDK_DISABLED":    "true",
		"QUEUE_CONNECTION":     "sync",
		"SESSION_DRIVER":       "memory",
		"SMS_SENDER":           "log",
		"WORKFLOW_STORE":       "memory",
	}
	for k, v := range extra {
		vars[k] = v
	}
	return config.NewEnv(vars)
}

func TestRelayRingBufferMonotonicSeqAndPolling(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.MaxSignalsPerRoom = 3
		cfg.SignalTTL = 10 * time.Minute
		cfg.EvictInterval = -1
		cfg.Now = clock.Now
	})
	defer relay.Close()

	// Validation errors.
	if _, err := relay.SendSignal("", rtc.Signal{FromID: "a", ToID: "b", Kind: rtc.SignalOffer}); !errors.Is(err, rtc.ErrRoomRequired) {
		t.Fatalf("empty room got %v, want ErrRoomRequired", err)
	}
	if _, err := relay.SendSignal("r1", rtc.Signal{FromID: "", ToID: "b", Kind: rtc.SignalOffer}); !errors.Is(err, rtc.ErrUserRequired) {
		t.Fatalf("empty sender got %v, want ErrUserRequired", err)
	}
	if _, err := relay.SendSignal("r1", rtc.Signal{FromID: "a", ToID: "a", Kind: rtc.SignalOffer}); !errors.Is(err, rtc.ErrSelfSignal) {
		t.Fatalf("self signal got %v, want ErrSelfSignal", err)
	}
	if _, err := relay.SendSignal("r1", rtc.Signal{FromID: "a", ToID: "b", Kind: "bogus"}); !errors.Is(err, rtc.ErrInvalidSignalKind) {
		t.Fatalf("invalid kind got %v, want ErrInvalidSignalKind", err)
	}

	if !rtc.IsOfferer("alice", "bob") || rtc.IsOfferer("bob", "alice") {
		t.Fatalf("IsOfferer tie-breaker unexpected")
	}

	// Send 4 signals into a ring buffer capped at 3 -> seq 1 is evicted, seq 2..4 remain.
	s1, err := relay.SendSignal("room-1", rtc.Signal{
		FromID:  "alice",
		ToID:    "bob",
		Kind:    rtc.SignalOffer,
		Payload: json.RawMessage(`{"type":"offer","sdp":"v=0"}`),
	})
	if err != nil || s1.Seq != 1 {
		t.Fatalf("s1 = (%+v, %v)", s1, err)
	}
	clock.Advance(time.Second)
	s2, err := relay.SendSignal("room-1", rtc.Signal{
		FromID:  "bob",
		ToID:    "alice",
		Kind:    rtc.SignalAnswer,
		Payload: json.RawMessage(`{"type":"answer","sdp":"v=0"}`),
	})
	if err != nil || s2.Seq != 2 {
		t.Fatalf("s2 = (%+v, %v)", s2, err)
	}
	clock.Advance(time.Second)
	s3, err := relay.SendSignal("room-1", rtc.Signal{
		FromID:  "alice",
		ToID:    "bob",
		Kind:    rtc.SignalICE,
		Payload: json.RawMessage(`{"candidate":"cand-1"}`),
	})
	if err != nil || s3.Seq != 3 {
		t.Fatalf("s3 = (%+v, %v)", s3, err)
	}
	clock.Advance(time.Second)
	// Broadcast (empty ToID) with ice-candidate kind and default empty payload check on bye.
	s4, err := relay.SendSignal("room-1", rtc.Signal{
		FromID: "alice",
		Kind:   rtc.SignalICECandidate,
	})
	if err != nil || s4.Seq != 4 || string(s4.Payload) != "{}" {
		t.Fatalf("s4 = (%+v, %v)", s4, err)
	}

	// Bob sees s3 (directed) and s4 (broadcast from alice), NOT s1 (evicted by ring cap) or s2 (from bob).
	bobSigs := relay.PollSignals("room-1", "bob", 0)
	if len(bobSigs) != 2 || bobSigs[0].Seq != 3 || bobSigs[1].Seq != 4 {
		t.Fatalf("bobSigs = %+v, want seqs [3, 4]", bobSigs)
	}
	// Cursor afterSeq=3 returns only seq 4.
	bobAfter3 := relay.PollSignals("room-1", "bob", 3)
	if len(bobAfter3) != 1 || bobAfter3[0].Seq != 4 {
		t.Fatalf("bobAfter3 = %+v, want [4]", bobAfter3)
	}
	// Alice sees s2 (from bob), NOT s4 (her own broadcast).
	aliceSigs := relay.PollSignals("room-1", "alice", 0)
	if len(aliceSigs) != 1 || aliceSigs[0].Seq != 2 {
		t.Fatalf("aliceSigs = %+v, want [2]", aliceSigs)
	}
	// PollSignalsSince works with timestamp cursor.
	bobSince := relay.PollSignalsSince("room-1", "bob", s3.CreatedAt)
	if len(bobSince) != 1 || bobSince[0].Seq != 4 {
		t.Fatalf("bobSince = %+v, want [4]", bobSince)
	}

	// Advance past SignalTTL -> EvictNow purges signals and idle room.
	clock.Advance(11 * time.Minute)
	evSigs, _ := relay.EvictNow()
	if evSigs != 3 || relay.RoomCount() != 0 {
		t.Fatalf("EvictNow = (%d, rooms=%d), want (3, 0)", evSigs, relay.RoomCount())
	}
}

func TestRelayParticipantsHeartbeatLeaveAndBackgroundEviction(t *testing.T) {
	t.Parallel()

	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.ParticipantTTL = 55 * time.Millisecond
		cfg.EvictInterval = 15 * time.Millisecond
	})
	defer relay.Close()

	p1 := relay.Heartbeat("room-a", rtc.Participant{
		UserID:       "alice",
		Name:         "Alice",
		AudioEnabled: true,
		VideoEnabled: true,
	})
	time.Sleep(5 * time.Millisecond)
	relay.Heartbeat("room-a", rtc.Participant{
		UserID:       "bob",
		Name:         "Bob",
		AudioEnabled: true,
	})

	// Second heartbeat preserves JoinedAt and Name while updating VideoEnabled.
	p1Updated := relay.Heartbeat("room-a", rtc.Participant{
		UserID:        "alice",
		AudioEnabled:  true,
		VideoEnabled:  false,
		ScreenSharing: true,
	})
	if !p1Updated.JoinedAt.Equal(p1.JoinedAt) || p1Updated.Name != "Alice" || !p1Updated.ScreenSharing {
		t.Fatalf("Heartbeat did not preserve JoinedAt/Name: %+v", p1Updated)
	}

	roster := relay.Participants("room-a")
	if len(roster) != 2 || roster[0].UserID != "alice" || roster[1].UserID != "bob" {
		t.Fatalf("Participants = %+v", roster)
	}

	if !relay.Leave("room-a", "bob") || relay.Leave("room-a", "bob") {
		t.Fatalf("Leave return value unexpected")
	}
	if relay.ParticipantCount("room-a") != 1 {
		t.Fatalf("ParticipantCount = %d, want 1", relay.ParticipantCount("room-a"))
	}

	// Background TTL eviction clears alice and removes empty room.
	waitUntil(t, 500*time.Millisecond, func() bool {
		return relay.ParticipantCount("room-a") == 0 && relay.RoomCount() == 0
	}, "background participant eviction")
}

func TestRelayServeSSEBackfillLiveDeliveryKeepAliveAndCloseRoom(t *testing.T) {
	t.Parallel()

	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.KeepAlive = 35 * time.Millisecond
		cfg.EvictInterval = -1
	})
	defer relay.Close()

	// Pre-send seq 1 and seq 2 to bob before SSE connects.
	if _, err := relay.SendSignal("room-sse", rtc.Signal{
		FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer, Payload: json.RawMessage(`{"sdp":"one"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := relay.SendSignal("room-sse", rtc.Signal{
		FromID: "alice", ToID: "bob", Kind: rtc.SignalICE, Payload: json.RawMessage(`{"candidate":"two"}`),
	}); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		relay.ServeSSE(w, r, "room-sse", "bob", 0)
	}))
	defer srv.Close()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Resume after seq 1 via Last-Event-ID -> should backfill seq 2 only!
	req.Header.Set("Last-Event-ID", "1")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	lines := make(chan string, 64)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()

	// Verify backfilled seq 2 arrived (and NOT seq 1).
	waitForLine(t, lines, func(l string) bool {
		if strings.Contains(l, `"one"`) {
			t.Errorf("should not receive seq 1 when Last-Event-ID=1")
		}
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"two"`)
	}, "backfilled seq 2")

	// Send live seq 3 and verify real-time delivery.
	if _, err := relay.SendSignal("room-sse", rtc.Signal{
		FromID: "alice", ToID: "bob", Kind: rtc.SignalBye,
	}); err != nil {
		t.Fatal(err)
	}
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"bye"`)
	}, "live seq 3 bye")

	// Verify keepalive comment arrives during idle period.
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, ":")
	}, "SSE keepalive comment")

	// Closing the room terminates the SSE stream cleanly.
	relay.CloseRoom("room-sse")
	drainClosed(t, lines, 500*time.Millisecond)
}

func TestTURNClientFallbackCloudflareAPIAndCache(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	// 1. Unconfigured client returns fallback public STUN servers.
	fallbackClient := rtc.NewTURNClient(rtc.DefaultTURNConfig())
	if fallbackClient.Configured() {
		t.Fatalf("empty TURNClient should not report Configured()")
	}
	fbRes, err := fallbackClient.GenerateICEServers(ctx)
	if err != nil {
		t.Fatalf("fallback GenerateICEServers: %v", err)
	}
	if fbRes.Source != "fallback" || len(fbRes.ICEServers) < 2 {
		t.Fatalf("unexpected fallback response: %+v", fbRes)
	}
	if !strings.Contains(strings.Join(fbRes.ICEServers[0].URLs, ","), "stun.cloudflare.com") {
		t.Fatalf("expected cloudflare STUN in fallback, got %+v", fbRes.ICEServers)
	}

	// 2. Configured client hits Cloudflare Calls TURN endpoint, caches, and parses both array & single-object shapes.
	var calls atomic.Int32
	var returnSingleObject atomic.Bool
	var returnError atomic.Bool

	cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		if r.URL.Path != "/v1/turn/keys/tok-123/credentials/generate-ice-servers" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer secret-abc" {
			t.Errorf("auth header = %q", r.Header.Get("Authorization"))
		}
		var body struct {
			TTL int `json:"ttl"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body.TTL <= 0 {
			t.Errorf("ttl = %d, want > 0", body.TTL)
		}
		if returnError.Load() {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":"upstream down"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if returnSingleObject.Load() {
			_, _ = w.Write([]byte(`{
				"iceServers": {
					"urls": "turn:turn.cloudflare.com:3478?transport=udp",
					"username": "single-u",
					"credential": "single-c"
				}
			}`))
			return
		}
		_, _ = w.Write([]byte(`{
			"iceServers": [
				{
					"urls": [
						"stun:stun.cloudflare.com:3478",
						"turn:turn.cloudflare.com:3478?transport=udp",
						"turns:turn.cloudflare.com:5349?transport=tcp"
					],
					"username": "cf-user",
					"credential": "cf-pass"
				}
			]
		}`))
	}))
	defer cfMock.Close()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	client := rtc.NewTURNClient(rtc.TURNConfig{
		TokenID:    "tok-123",
		APIToken:   "secret-abc",
		BaseURL:    cfMock.URL,
		TTLSeconds: 3600,
		CacheTTL:   2 * time.Minute,
		Now:        clock.Now,
	})
	if !client.Configured() {
		t.Fatalf("expected Configured() == true")
	}

	res1, err := client.GenerateICEServers(ctx)
	if err != nil {
		t.Fatalf("GenerateICEServers #1: %v", err)
	}
	if res1.Source != "cloudflare" || len(res1.ICEServers) != 1 || res1.ICEServers[0].Username != "cf-user" || len(res1.ICEServers[0].URLs) != 3 {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	// Mutating returned slice must not corrupt cache.
	res1.ICEServers[0].URLs[0] = "mutated"

	// Second call within CacheTTL hits cache (calls stays 1).
	res2, err := client.GenerateICEServers(ctx)
	if err != nil {
		t.Fatalf("GenerateICEServers #2: %v", err)
	}
	if calls.Load() != 1 || res2.ICEServers[0].URLs[0] != "stun:stun.cloudflare.com:3478" {
		t.Fatalf("cache hit failed: calls=%d urls=%v", calls.Load(), res2.ICEServers[0].URLs)
	}

	// Advance past CacheTTL -> fetches fresh credentials (test single-object + string urls shape!).
	returnSingleObject.Store(true)
	clock.Advance(3 * time.Minute)
	res3, err := client.GenerateICEServers(ctx)
	if err != nil {
		t.Fatalf("GenerateICEServers #3: %v", err)
	}
	if calls.Load() != 2 || res3.ICEServers[0].Username != "single-u" || len(res3.ICEServers[0].URLs) != 1 {
		t.Fatalf("unexpected single-object parse: calls=%d res=%+v", calls.Load(), res3)
	}

	// Upstream error propagates when FallbackOnError is false.
	client.InvalidateCache()
	returnError.Store(true)
	if _, err := client.GenerateICEServers(ctx); err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("got %v, want 502 error", err)
	}

	// Upstream error falls back cleanly when FallbackOnError is true.
	client.Reconfigure(rtc.TURNConfig{
		TokenID:         "tok-123",
		APIToken:        "secret-abc",
		BaseURL:         cfMock.URL,
		TTLSeconds:      3600,
		FallbackOnError: true,
		Now:             clock.Now,
	})
	fbErrRes, err := client.GenerateICEServers(ctx)
	if err != nil || fbErrRes.Source != "fallback" {
		t.Fatalf("FallbackOnError failed: (%+v, %v)", fbErrRes, err)
	}
}

func TestLaravelPackageIntegration(t *testing.T) {
	t.Parallel()

	cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"iceServers":[{"urls":["stun:stun.cloudflare.com:3478"],"username":"u","credential":"p"}]}`))
	}))
	defer cfMock.Close()

	svc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.RoutePrefix = "/rtc"
	})
	defer svc.Close()

	env := newTestEnv(map[string]string{
		"CLOUDFLARE_TURN_TOKEN_ID":  "tok-env",
		"CLOUDFLARE_TURN_API_TOKEN": "api-env",
		"CLOUDFLARE_TURN_BASE_URL":  cfMock.URL,
		"CLOUDFLARE_TURN_TTL":       "1800",
		"RTC_MAX_SIGNALS_PER_ROOM":  "128",
	})
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{svc},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	if rtc.From(app.Context(context.Background())) != svc {
		t.Fatalf("rtc.From did not return registered Service")
	}
	if got := svc.Config().Relay.MaxSignalsPerRoom; got != 128 {
		t.Fatalf("MaxSignalsPerRoom = %d, want 128", got)
	}

	srv := httptest.NewServer(app)
	defer srv.Close()

	// 1. Test mounted GET /api/rtc/ice-servers.
	iceResp, err := srv.Client().Get(srv.URL + "/api/rtc/ice-servers")
	if err != nil {
		t.Fatal(err)
	}
	defer iceResp.Body.Close()
	if iceResp.StatusCode != http.StatusOK {
		t.Fatalf("ice-servers status = %d, want 200", iceResp.StatusCode)
	}
	var icePayload rtc.ICEServersResponse
	if err := json.NewDecoder(iceResp.Body).Decode(&icePayload); err != nil {
		t.Fatal(err)
	}
	if icePayload.Source != "cloudflare" || icePayload.TTLSeconds != 1800 || len(icePayload.ICEServers) != 1 {
		t.Fatalf("unexpected icePayload: %+v", icePayload)
	}

	// 2. Test mounted GET /api/rtc/rooms/{room}/stream Laravel SSE handler.
	if _, err := svc.Relay.SendSignal("cowork-7", rtc.Signal{
		FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer, Payload: json.RawMessage(`{"sdp":"laravel-offer"}`),
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/rtc/rooms/cowork-7/stream?userId=bob", nil)
	if err != nil {
		t.Fatal(err)
	}
	sseResp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", sseResp.StatusCode)
	}

	lines := make(chan string, 32)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	waitForLine(t, lines, func(l string) bool {
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"laravel-offer"`)
	}, "Laravel RTC SSE offer")
	cancel()
	drainClosed(t, lines, 500*time.Millisecond)

	// 3. Startup validation failure on invalid TURN TTL.
	badSvc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.TURN.TTLSeconds = -5
	})
	defer badSvc.Close()
	badEnv := newTestEnv(nil)
	if _, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(badEnv),
		Env:      badEnv,
		Packages: []laravel.Package{badSvc},
	}); err == nil || !strings.Contains(err.Error(), "TTLSeconds") {
		t.Fatalf("got %v, want TTLSeconds validation error", err)
	}
}

func TestConcurrentRaceAndNoGoroutineLeaks(t *testing.T) {
	// Not parallel so goroutine leak baseline check is clean.
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.MaxSignalsPerRoom = 32
		cfg.SignalTTL = 100 * time.Millisecond
		cfg.ParticipantTTL = 100 * time.Millisecond
		cfg.EvictInterval = 10 * time.Millisecond
	})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			room := fmt.Sprintf("room-%d", id%2)
			uid := fmt.Sprintf("user-%d", id)
			peer := fmt.Sprintf("user-%d", (id+1)%8)
			sub := relay.Subscribe(room, uid, 0)
			defer sub.Close()

			for i := 0; i < 40; i++ {
				relay.Heartbeat(room, rtc.Participant{UserID: uid, AudioEnabled: true})
				_, _ = relay.SendSignal(room, rtc.Signal{
					FromID: uid,
					ToID:   peer,
					Kind:   rtc.SignalICE,
				})
				_ = relay.PollSignals(room, uid, 0)
				_ = relay.Participants(room)
			}
			relay.Leave(room, uid)
		}(g)
	}
	wg.Wait()

	if err := relay.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := relay.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	waitUntil(t, 500*time.Millisecond, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+2
	}, fmt.Sprintf("goroutines to return near baseline %d (current %d)", baseline, runtime.NumGoroutine()))
}

func waitForLine(t *testing.T, lines <-chan string, match func(string) bool, desc string) {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatalf("stream closed before receiving %s", desc)
			}
			if match(line) {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %s", desc)
		}
	}
}

func drainClosed(t *testing.T, ch <-chan string, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for stream to close")
		}
	}
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}
