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
	"go.laravel.com/web"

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
		cfg.ParticipantTTL = 250 * time.Millisecond
		cfg.EvictInterval = 25 * time.Millisecond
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
	waitUntil(t, 2*time.Second, func() bool {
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
		cfg.AllowUnauthenticatedICEServers = true
		cfg.AllowUnauthenticatedStream = true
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
		cfg.MaxSignalsPerRoom = 64
		cfg.SubscriberBuffer = 128
		cfg.SignalTTL = 2 * time.Second
		cfg.ParticipantTTL = 2 * time.Second
		cfg.EvictInterval = 10 * time.Millisecond
	})

	const workers = 8
	var ready sync.WaitGroup
	ready.Add(workers)
	var sentDone sync.WaitGroup
	sentDone.Add(workers)
	start := make(chan struct{})

	var received [workers]atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			room := fmt.Sprintf("room-%d", id%2)
			uid := fmt.Sprintf("user-%d", id)
			// Target a peer in the SAME room (id%2 == (id+2)%2).
			peer := fmt.Sprintf("user-%d", (id+2)%workers)
			sub, err := relay.TrySubscribe(room, uid, 0)
			if err != nil {
				t.Errorf("TrySubscribe(%s, %s): %v", room, uid, err)
				ready.Done()
				sentDone.Done()
				return
			}
			defer sub.Close()

			drainDone := make(chan struct{})
			go func() {
				defer close(drainDone)
				for range sub.Signals() {
					received[id].Add(1)
				}
			}()

			ready.Done()
			<-start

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
			sentDone.Done()
			sentDone.Wait()
			relay.Leave(room, uid)
			sub.Close()
			<-drainDone
		}(g)
	}
	ready.Wait()
	close(start)
	wg.Wait()

	for i := 0; i < workers; i++ {
		if got := received[i].Load(); got == 0 {
			t.Fatalf("worker %d received 0 signals, expected > 0 deliveries", i)
		}
	}

	// Deterministic concurrent CloseRoom + subscriber cancellation phase.
	var closeWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		sub, err := relay.TrySubscribe("room-close", fmt.Sprintf("u-%d", i), 0)
		if err != nil {
			t.Fatalf("TrySubscribe room-close: %v", err)
		}
		closeWG.Add(1)
		go func(s *rtc.SignalSubscription) {
			defer closeWG.Done()
			for range s.Signals() {
			}
			s.Close()
		}(sub)
	}
	relay.CloseRoom("room-close")
	closeWG.Wait()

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

func TestAuthorizeStreamAndICEServersHooks(t *testing.T) {
	t.Parallel()

	svc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.RoutePrefix = "/rtc"
		cfg.AuthorizeICEServers = func(r *web.Request) error {
			if r.Header.Get("X-Auth-User") == "" {
				return errors.New("unauthenticated")
			}
			return nil
		}
		cfg.AuthorizeStream = func(r *web.Request, roomID, _ string) (string, error) {
			uid := r.Header.Get("X-Auth-User")
			if uid == "" || roomID != "allowed-room" {
				return "", errors.New("forbidden")
			}
			return uid, nil
		}
	})
	defer svc.Close()

	env := newTestEnv(nil)
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{svc},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	// Unauthenticated /ice-servers -> 403.
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/rtc/ice-servers", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unauthed /ice-servers status = %d, want 403", rec.Code)
	}

	// Authenticated /ice-servers -> 200.
	recOK := httptest.NewRecorder()
	reqOK := httptest.NewRequest(http.MethodGet, "/api/rtc/ice-servers", nil)
	reqOK.Header.Set("X-Auth-User", "alice")
	app.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("authed /ice-servers status = %d, want 200", recOK.Code)
	}

	// Unauthorized room -> 403 even if query ?userId=victim is supplied.
	recStreamDenied := httptest.NewRecorder()
	reqDenied := httptest.NewRequest(http.MethodGet, "/api/rtc/rooms/secret-room/stream?userId=victim", nil)
	reqDenied.Header.Set("X-Auth-User", "attacker")
	app.ServeHTTP(recStreamDenied, reqDenied)
	if recStreamDenied.Code != http.StatusForbidden {
		t.Fatalf("unauthorized room stream status = %d, want 403", recStreamDenied.Code)
	}

	// Authorized room ignores spoofed ?userId=victim and streams only for authenticated user ("alice").
	_, _ = svc.Relay.SendSignal("allowed-room", rtc.Signal{
		FromID: "bob", ToID: "victim", Kind: rtc.SignalOffer, Payload: json.RawMessage(`{"secret":"for-victim"}`),
	})
	_, _ = svc.Relay.SendSignal("allowed-room", rtc.Signal{
		FromID: "bob", ToID: "alice", Kind: rtc.SignalOffer, Payload: json.RawMessage(`{"msg":"for-alice"}`),
	})

	srv := httptest.NewServer(app)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/rtc/rooms/allowed-room/stream?userId=victim", nil)
	req.Header.Set("X-Auth-User", "alice")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	lines := make(chan string, 32)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	waitForLine(t, lines, func(l string) bool {
		if strings.Contains(l, "for-victim") {
			t.Errorf("leaked victim signal despite AuthorizeStream returning alice")
		}
		return strings.HasPrefix(l, "data:") && strings.Contains(l, "for-alice")
	}, "alice signal")
	cancel()
	drainClosed(t, lines, 500*time.Millisecond)
}

func TestTURNCacheHalfTTLCapAndSingleFlight(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(25 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"iceServers":[{"urls":["turn:turn.cloudflare.com:3478"],"username":"u","credential":"p"}]}`))
	}))
	defer cfMock.Close()

	client := rtc.NewTURNClient(rtc.TURNConfig{
		TokenID:    "tok",
		APIToken:   "sec",
		BaseURL:    cfMock.URL,
		TTLSeconds: 60,
		CacheTTL:   60 * time.Second, // must be clamped to ttl/2 (30s)
		Now:        clock.Now,
	})

	// 10 concurrent cache-miss callers must coalesce into 1 upstream fetch.
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := client.GenerateICEServers(context.Background())
			if err != nil || res.Source != "cloudflare" {
				t.Errorf("GenerateICEServers = (%+v, %v)", res, err)
			}
		}()
	}
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("concurrent TURN upstream calls = %d, want 1 (single-flight)", got)
	}

	// Advancing 31s (> ttl/2 = 30s) must expire cache even though CacheTTL was 60s.
	clock.Advance(31 * time.Second)
	if _, err := client.GenerateICEServers(context.Background()); err != nil {
		t.Fatalf("refresh GenerateICEServers: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("calls after ttl/2 elapsed = %d, want 2", got)
	}
}

func TestRelaySeqMonotonicAcrossRoomRecreationSlowConsumerAndLimits(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.SignalTTL = 5 * time.Minute
		cfg.ParticipantTTL = 30 * time.Second
		cfg.MaxPayloadBytes = 64
		cfg.MaxRooms = 2
		cfg.SubscriberBuffer = 2
		cfg.EvictInterval = -1
		cfg.Now = clock.Now
	})
	defer relay.Close()

	// 1. Sequence stays monotonic across room eviction & recreation.
	s1, err := relay.SendSignal("room-mono", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer})
	if err != nil || s1.Seq != 1 {
		t.Fatalf("s1 = (%+v, %v)", s1, err)
	}
	clock.Advance(10 * time.Minute)
	relay.EvictNow()
	if relay.RoomCount() != 0 {
		t.Fatalf("expected room evicted, count=%d", relay.RoomCount())
	}
	s2, err := relay.SendSignal("room-mono", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer})
	if err != nil || s2.Seq <= s1.Seq {
		t.Fatalf("seq reset after room GC: s1=%d s2=%d err=%v", s1.Seq, s2.Seq, err)
	}
	if polled := relay.PollSignals("room-mono", "bob", s1.Seq); len(polled) != 1 || polled[0].Seq != s2.Seq {
		t.Fatalf("PollSignals after room recreation = %+v, want seq %d", polled, s2.Seq)
	}

	// 2. Future timestamps are clamped so TTL eviction cannot be bypassed.
	future := clock.Now().Add(365 * 24 * time.Hour)
	sf, err := relay.SendSignal("room-mono", rtc.Signal{
		FromID:    "alice",
		ToID:      "bob",
		Kind:      rtc.SignalICE,
		CreatedAt: future,
	})
	if err != nil || sf.CreatedAt.After(clock.Now()) {
		t.Fatalf("future signal timestamp not clamped: %+v", sf)
	}
	pf := relay.Heartbeat("room-mono", rtc.Participant{
		UserID:     "alice",
		LastSeenAt: future,
		JoinedAt:   future,
		Meta:       map[string]any{"settings": map[string]any{"muted": false}},
	})
	if pf.LastSeenAt.After(clock.Now()) || pf.JoinedAt.After(clock.Now()) {
		t.Fatalf("future participant timestamps not clamped: %+v", pf)
	}

	// 3. Deep-clone Participant.Meta prevents silent mutation.
	pf.Meta["settings"].(map[string]any)["muted"] = true
	roster := relay.Participants("room-mono")
	if len(roster) != 1 || roster[0].Meta["settings"].(map[string]any)["muted"] != false {
		t.Fatalf("Participant.Meta was shallow-copied and mutated: %+v", roster)
	}

	// 4. Slow subscriber closes on overflow instead of silently dropping the offer.
	sub := relay.Subscribe("room-slow", "bob", 0)
	defer sub.Close()
	for i := 0; i < 16; i++ {
		_, _ = relay.SendSignal("room-slow", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalICE})
	}
	closed := false
	deadline := time.After(500 * time.Millisecond)
	for !closed {
		select {
		case _, ok := <-sub.Signals():
			if !ok {
				closed = true
			}
		case <-deadline:
			t.Fatal("expected overflowing subscriber channel to close for Last-Event-ID reconnect")
		}
	}

	// 5. Payload cap and MaxRooms enforced.
	if _, err := relay.SendSignal("room-mono", rtc.Signal{
		FromID:  "alice",
		ToID:    "bob",
		Kind:    rtc.SignalOffer,
		Payload: json.RawMessage(`"` + strings.Repeat("x", 100) + `"`),
	}); !errors.Is(err, rtc.ErrPayloadTooLarge) {
		t.Fatalf("oversized payload err = %v, want ErrPayloadTooLarge", err)
	}
	if _, err := relay.SendSignal("room-third", rtc.Signal{
		FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer,
	}); !errors.Is(err, rtc.ErrLimitExceeded) {
		t.Fatalf("third room err = %v, want ErrLimitExceeded", err)
	}
}

func TestFailClosedByDefaultWithoutAuthorizersAndContextPropagation(t *testing.T) {
	t.Parallel()

	// 1. Default Service with no AuthorizeStream / AuthorizeICEServers MUST return 403 on both routes.
	svc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.RoutePrefix = "/rtc"
	})
	defer svc.Close()

	env := newTestEnv(nil)
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{svc},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	recICE := httptest.NewRecorder()
	app.ServeHTTP(recICE, httptest.NewRequest(http.MethodGet, "/api/rtc/ice-servers", nil))
	if recICE.Code != http.StatusForbidden {
		t.Fatalf("default /ice-servers status = %d, want 403", recICE.Code)
	}

	recStream := httptest.NewRecorder()
	app.ServeHTTP(recStream, httptest.NewRequest(http.MethodGet, "/api/rtc/rooms/room-1/stream?userId=alice", nil))
	if recStream.Code != http.StatusForbidden {
		t.Fatalf("default /rooms/room-1/stream status = %d, want 403", recStream.Code)
	}

	// 2. Request context cancellation propagates into TURNClient.GenerateICEServers.
	unblock := make(chan struct{})
	defer close(unblock)
	cfSlow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	}))
	defer cfSlow.Close()

	ctxSvc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.AllowUnauthenticatedICEServers = true
		cfg.TURN.TokenID = "tok-cancel"
		cfg.TURN.APIToken = "api-cancel"
		cfg.TURN.BaseURL = cfSlow.URL
	})
	defer ctxSvc.Close()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodGet, "/api/rtc/ice-servers", nil).WithContext(canceledCtx)
	resp := ctxSvc.ICEServersHandler(web.NewRequest(req))
	if resp.Status < 400 && resp.Cause() == nil {
		t.Fatalf("expected failed response for canceled request context, got status=%d cause=%v", resp.Status, resp.Cause())
	}
}

func TestRelayDefaultLimitsAndOverflowSubscriberCleanup(t *testing.T) {
	t.Parallel()

	// 1. Zero or negative MaxRooms & MaxParticipantsPerRoom fall back to non-zero defaults (1000 & 64).
	svc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.Relay.MaxRooms = 0
		cfg.Relay.MaxParticipantsPerRoom = -5
	})
	defer svc.Close()

	if got := svc.Config().Relay.MaxRooms; got != rtc.DefaultMaxRooms {
		t.Fatalf("default MaxRooms = %d, want %d", got, rtc.DefaultMaxRooms)
	}
	if got := svc.Config().Relay.MaxParticipantsPerRoom; got != rtc.DefaultMaxParticipantsPerRoom {
		t.Fatalf("default MaxParticipantsPerRoom = %d, want %d", got, rtc.DefaultMaxParticipantsPerRoom)
	}

	// Enforces DefaultMaxParticipantsPerRoom (64): 65th participant is rejected.
	for i := 0; i < rtc.DefaultMaxParticipantsPerRoom; i++ {
		p := svc.Relay.Heartbeat("room-cap", rtc.Participant{UserID: fmt.Sprintf("u-%d", i)})
		if p.UserID == "" {
			t.Fatalf("participant %d unexpectedly rejected", i)
		}
	}
	if extra := svc.Relay.Heartbeat("room-cap", rtc.Participant{UserID: "u-overflow"}); extra.UserID != "" {
		t.Fatalf("expected 65th participant to be rejected, got %+v", extra)
	}

	// 2. Closed overflow subscribers are removed from room.subscribers so MaxSubscribersPerRoom
	// is not permanently exhausted and empty rooms GC cleanly.
	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.EvictInterval = -1
		cfg.SignalTTL = time.Minute
		cfg.SubscriberBuffer = 2
		cfg.MaxSubscribersPerRoom = 1
		cfg.Now = clock.Now
	})
	defer relay.Close()

	// Attach sub1 and overflow it WITHOUT calling sub1.Close().
	// Note: Subscribe allocates buffer >= len(backfill)+8, so send > 8 signals to guarantee overflow.
	sub1 := relay.Subscribe("room-overflow", "bob", 0)
	const overflowCount = 20
	for i := 0; i < overflowCount; i++ {
		if _, err := relay.SendSignal("room-overflow", rtc.Signal{
			FromID: "alice",
			ToID:   "bob",
			Kind:   rtc.SignalICE,
		}); err != nil {
			t.Fatalf("SendSignal %d: %v", i, err)
		}
	}

	// Drain sub1 with timeout until closed to confirm overflow closed it.
	sub1Closed := false
	deadline := time.After(500 * time.Millisecond)
	for !sub1Closed {
		select {
		case _, ok := <-sub1.Signals():
			if !ok {
				sub1Closed = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for overflowing sub1 channel to close")
		}
	}

	// Even before sub1.Close() is called, sub2 MUST succeed under MaxSubscribersPerRoom=1!
	sub2 := relay.Subscribe("room-overflow", "bob", overflowCount)
	defer sub2.Close()
	if _, err := relay.SendSignal("room-overflow", rtc.Signal{
		FromID: "alice",
		ToID:   "bob",
		Kind:   rtc.SignalBye,
	}); err != nil {
		t.Fatalf("SendSignal live for sub2: %v", err)
	}
	select {
	case sig, ok := <-sub2.Signals():
		if !ok || sig.Kind != rtc.SignalBye {
			t.Fatalf("expected live SignalBye on sub2, got (%+v, ok=%v)", sig, ok)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for live signal on sub2 after overflow cleanup")
	}

	// Close sub2, advance past SignalTTL, and verify room is fully evicted even though sub1.Close() was never called.
	sub2.Close()
	clock.Advance(2 * time.Minute)
	relay.EvictNow()
	if relay.RoomCount() != 0 {
		t.Fatalf("expected room GC after overflow cleanup, RoomCount=%d", relay.RoomCount())
	}
	sub1.Close()
}

func TestRelayExpiredParticipantsLazyEvictionAndRejoin(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.MaxParticipantsPerRoom = 1
		cfg.ParticipantTTL = 30 * time.Second
		cfg.EvictInterval = -1
		cfg.Now = clock.Now
	})
	defer relay.Close()

	alice1 := relay.Heartbeat("room-cap", rtc.Participant{
		UserID:    "alice",
		Name:      "Alice Old",
		AvatarURL: "https://example.com/old.png",
	})
	if alice1.UserID != "alice" {
		t.Fatalf("expected alice to join, got %+v", alice1)
	}

	// While Alice is active, Bob is rejected.
	if bob := relay.Heartbeat("room-cap", rtc.Participant{UserID: "bob"}); bob.UserID != "" {
		t.Fatalf("expected bob rejected while room full, got %+v", bob)
	}

	// Advance past ParticipantTTL without calling EvictNow().
	clock.Advance(31 * time.Second)

	bob := relay.Heartbeat("room-cap", rtc.Participant{UserID: "bob", Name: "Bob"})
	if bob.UserID != "bob" {
		t.Fatalf("expected bob to join after alice expired, got %+v", bob)
	}

	// Expire Bob and have Alice rejoin; she must get a fresh JoinedAt and not inherit stale Name/AvatarURL.
	clock.Advance(31 * time.Second)
	rejoinTime := clock.Now()
	alice2 := relay.Heartbeat("room-cap", rtc.Participant{
		UserID:   "alice",
		JoinedAt: alice1.JoinedAt, // stale caller timestamp must not be inherited
	})
	if !alice2.JoinedAt.Equal(rejoinTime) {
		t.Fatalf("alice2.JoinedAt = %v, want fresh %v", alice2.JoinedAt, rejoinTime)
	}
	if alice2.Name != "" || alice2.AvatarURL != "" {
		t.Fatalf("rejoining expired alice inherited old profile: %+v", alice2)
	}
}

func TestRelayExpiredRoomsReclaimedAtMaxRooms(t *testing.T) {
	t.Parallel()

	t.Run("signal-only room", func(t *testing.T) {
		t.Parallel()
		clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
		relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
			cfg.MaxRooms = 1
			cfg.SignalTTL = time.Minute
			cfg.EvictInterval = -1
			cfg.Now = clock.Now
		})
		defer relay.Close()

		if _, err := relay.SendSignal("room-a", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer}); err != nil {
			t.Fatal(err)
		}
		if _, err := relay.SendSignal("room-b", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer}); !errors.Is(err, rtc.ErrLimitExceeded) {
			t.Fatalf("expected ErrLimitExceeded while room-a active, got %v", err)
		}

		clock.Advance(61 * time.Second)
		if _, err := relay.SendSignal("room-b", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer}); err != nil {
			t.Fatalf("expected room-b to reclaim expired room-a, got %v", err)
		}
		if relay.RoomCount() != 1 {
			t.Fatalf("RoomCount = %d, want 1", relay.RoomCount())
		}
	})

	t.Run("participant-only room", func(t *testing.T) {
		t.Parallel()
		clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
		relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
			cfg.MaxRooms = 1
			cfg.ParticipantTTL = 30 * time.Second
			cfg.EvictInterval = -1
			cfg.Now = clock.Now
		})
		defer relay.Close()

		if p := relay.Heartbeat("room-a", rtc.Participant{UserID: "alice"}); p.UserID != "alice" {
			t.Fatalf("expected alice heartbeat in room-a, got %+v", p)
		}
		if p := relay.Heartbeat("room-b", rtc.Participant{UserID: "bob"}); p.UserID != "" {
			t.Fatalf("expected room-b rejected while room-a active, got %+v", p)
		}

		clock.Advance(31 * time.Second)
		if p := relay.Heartbeat("room-b", rtc.Participant{UserID: "bob"}); p.UserID != "bob" {
			t.Fatalf("expected room-b to reclaim expired participant-only room-a, got %+v", p)
		}
	})
}

func TestSSEReconnectLastEventIDPrecedence(t *testing.T) {
	t.Parallel()

	svc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.RoutePrefix = "/rtc"
		cfg.AllowUnauthenticatedStream = true
	})
	defer svc.Close()

	env := newTestEnv(nil)
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{svc},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	for i := 1; i <= 4; i++ {
		if _, err := svc.Relay.SendSignal("room-reconn", rtc.Signal{
			FromID:  "alice",
			ToID:    "bob",
			Kind:    rtc.SignalICE,
			Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	srv := httptest.NewServer(app)
	defer srv.Close()

	// Reconnect using original ?afterSeq=1 URL with Last-Event-ID: 3 -> must receive only seq 4.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/rtc/rooms/room-reconn/stream?userId=bob&afterSeq=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Last-Event-ID", "3")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	lines := make(chan string, 32)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	waitForLine(t, lines, func(l string) bool {
		if strings.Contains(l, `"n":1`) || strings.Contains(l, `"n":2`) || strings.Contains(l, `"n":3`) {
			t.Errorf("replayed already-delivered event despite Last-Event-ID=3: %s", l)
		}
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"n":4`)
	}, "seq 4 after reconnect")
	cancel()
	drainClosed(t, lines, 500*time.Millisecond)

	// Invalid Last-Event-ID falls back to ?afterSeq=3 -> receives seq 4.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	req2, err := http.NewRequestWithContext(ctx2, http.MethodGet, srv.URL+"/api/rtc/rooms/room-reconn/stream?userId=bob&afterSeq=3", nil)
	if err != nil {
		t.Fatal(err)
	}
	req2.Header.Set("Last-Event-ID", "not-a-number")
	resp2, err := srv.Client().Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	lines2 := make(chan string, 32)
	go func() {
		defer close(lines2)
		sc := bufio.NewScanner(resp2.Body)
		for sc.Scan() {
			lines2 <- sc.Text()
		}
	}()
	waitForLine(t, lines2, func(l string) bool {
		if strings.Contains(l, `"n":1`) || strings.Contains(l, `"n":2`) || strings.Contains(l, `"n":3`) {
			t.Errorf("unexpected replay with invalid Last-Event-ID and afterSeq=3: %s", l)
		}
		return strings.HasPrefix(l, "data:") && strings.Contains(l, `"n":4`)
	}, "seq 4 via query fallback")
	cancel2()
	drainClosed(t, lines2, 500*time.Millisecond)
}

func TestSubscribeErrorHandlingHTTPAndLaravel(t *testing.T) {
	t.Parallel()

	svc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.Relay.MaxRooms = 1
		cfg.Relay.MaxSubscribersPerRoom = 1
		cfg.RoutePrefix = "/rtc"
		cfg.AllowUnauthenticatedStream = true
	})
	defer svc.Close()

	env := newTestEnv(nil)
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{svc},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	defer app.Close()

	// Invalid arguments via TrySubscribe and ServeSSE.
	if _, err := svc.Relay.TrySubscribe("", "bob", 0); !errors.Is(err, rtc.ErrRoomRequired) {
		t.Fatalf("empty room err = %v, want ErrRoomRequired", err)
	}
	if _, err := svc.Relay.TrySubscribe("r1", "", 0); !errors.Is(err, rtc.ErrUserRequired) {
		t.Fatalf("empty user err = %v, want ErrUserRequired", err)
	}
	recBad := httptest.NewRecorder()
	svc.Relay.ServeSSE(recBad, httptest.NewRequest(http.MethodGet, "/", nil), "", "bob", 0)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("ServeSSE empty room status = %d, want 400", recBad.Code)
	}

	// Occupy the single room & subscriber slot.
	sub1, err := svc.Relay.TrySubscribe("room-1", "alice", 0)
	if err != nil {
		t.Fatalf("TrySubscribe room-1: %v", err)
	}

	// Exhausted subscriber limit -> 429 on both ServeSSE and Laravel Stream.
	recSubLimit := httptest.NewRecorder()
	svc.Relay.ServeSSE(recSubLimit, httptest.NewRequest(http.MethodGet, "/", nil), "room-1", "bob", 0)
	if recSubLimit.Code != http.StatusTooManyRequests {
		t.Fatalf("ServeSSE subscriber limit status = %d, want 429", recSubLimit.Code)
	}
	recLaravelSubLimit := httptest.NewRecorder()
	app.ServeHTTP(recLaravelSubLimit, httptest.NewRequest(http.MethodGet, "/api/rtc/rooms/room-1/stream?userId=bob", nil))
	if recLaravelSubLimit.Code != http.StatusTooManyRequests {
		t.Fatalf("Laravel Stream subscriber limit status = %d, want 429", recLaravelSubLimit.Code)
	}

	// Exhausted room limit -> 429 on both ServeSSE and Laravel Stream.
	recRoomLimit := httptest.NewRecorder()
	svc.Relay.ServeSSE(recRoomLimit, httptest.NewRequest(http.MethodGet, "/", nil), "room-2", "bob", 0)
	if recRoomLimit.Code != http.StatusTooManyRequests {
		t.Fatalf("ServeSSE room limit status = %d, want 429", recRoomLimit.Code)
	}
	recLaravelRoomLimit := httptest.NewRecorder()
	app.ServeHTTP(recLaravelRoomLimit, httptest.NewRequest(http.MethodGet, "/api/rtc/rooms/room-2/stream?userId=bob", nil))
	if recLaravelRoomLimit.Code != http.StatusTooManyRequests {
		t.Fatalf("Laravel Stream room limit status = %d, want 429", recLaravelRoomLimit.Code)
	}

	// Verify failed admissions did not leave stray rooms or subscribers behind.
	sub1.Close()
	if svc.Relay.RoomCount() != 0 {
		t.Fatalf("RoomCount after closing sub1 = %d, want 0", svc.Relay.RoomCount())
	}

	// Closed relay -> 503 on both ServeSSE and Laravel Stream.
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	recClosed := httptest.NewRecorder()
	svc.Relay.ServeSSE(recClosed, httptest.NewRequest(http.MethodGet, "/", nil), "room-1", "alice", 0)
	if recClosed.Code != http.StatusServiceUnavailable {
		t.Fatalf("ServeSSE closed status = %d, want 503", recClosed.Code)
	}
	recLaravelClosed := httptest.NewRecorder()
	app.ServeHTTP(recLaravelClosed, httptest.NewRequest(http.MethodGet, "/api/rtc/rooms/room-1/stream?userId=alice", nil))
	if recLaravelClosed.Code != http.StatusServiceUnavailable {
		t.Fatalf("Laravel Stream closed status = %d, want 503", recLaravelClosed.Code)
	}
}

func TestStandaloneRelayInvalidConfigValidationAndNoPanic(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		fn   func(*rtc.RelayConfig)
	}{
		{"negative MaxSignalsPerRoom", func(c *rtc.RelayConfig) { c.MaxSignalsPerRoom = -1 }},
		{"negative SignalTTL", func(c *rtc.RelayConfig) { c.SignalTTL = -time.Second }},
		{"negative ParticipantTTL", func(c *rtc.RelayConfig) { c.ParticipantTTL = -time.Second }},
		{"negative KeepAlive", func(c *rtc.RelayConfig) { c.KeepAlive = -time.Second }},
		{"negative SubscriberBuffer", func(c *rtc.RelayConfig) { c.SubscriberBuffer = -4 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if r, err := rtc.TryNewRelay(func(c *rtc.RelayConfig) {
				c.EvictInterval = -1
				tc.fn(c)
			}); err == nil {
				r.Close()
				t.Fatalf("TryNewRelay unexpectedly succeeded for %s", tc.name)
			}

			// Standalone NewRelay must not panic on SendSignal / Subscribe / Heartbeat.
			r := rtc.NewRelay(func(c *rtc.RelayConfig) {
				c.EvictInterval = -1
				tc.fn(c)
			})
			defer r.Close()
			if _, err := r.SendSignal("room-1", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer}); err != nil {
				t.Fatalf("SendSignal with sanitized config failed: %v", err)
			}
			sub, err := r.TrySubscribe("room-1", "bob", 0)
			if err != nil {
				t.Fatalf("TrySubscribe with sanitized config failed: %v", err)
			}
			sub.Close()
		})
	}
}

func TestSendSignalRejectsInvalidJSONAndExpiredTimestamp(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.SignalTTL = time.Minute
		cfg.EvictInterval = -1
		cfg.Now = clock.Now
	})
	defer relay.Close()

	sub, err := relay.TrySubscribe("room-val", "bob", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	// Malformed JSON payload rejected without consuming seq or notifying subscriber.
	if _, err := relay.SendSignal("room-val", rtc.Signal{
		FromID:  "alice",
		ToID:    "bob",
		Kind:    rtc.SignalOffer,
		Payload: json.RawMessage(`{"broken":`),
	}); !errors.Is(err, rtc.ErrInvalidPayload) {
		t.Fatalf("malformed JSON err = %v, want ErrInvalidPayload", err)
	}

	// Expired CreatedAt rejected without storing or delivering.
	if _, err := relay.SendSignal("room-val", rtc.Signal{
		FromID:    "alice",
		ToID:      "bob",
		Kind:      rtc.SignalOffer,
		CreatedAt: clock.Now().Add(-61 * time.Second),
	}); !errors.Is(err, rtc.ErrSignalExpired) {
		t.Fatalf("expired signal err = %v, want ErrSignalExpired", err)
	}

	if polled := relay.PollSignals("room-val", "bob", 0); len(polled) != 0 {
		t.Fatalf("expected 0 polled signals, got %+v", polled)
	}
	select {
	case sig := <-sub.Signals():
		t.Fatalf("unexpected live signal delivered: %+v", sig)
	default:
	}

	// Next valid signal gets seq 1.
	sig, err := relay.SendSignal("room-val", rtc.Signal{
		FromID:  "alice",
		ToID:    "bob",
		Kind:    rtc.SignalOffer,
		Payload: json.RawMessage(`{"ok":true}`),
	})
	if err != nil || sig.Seq != 1 {
		t.Fatalf("valid signal = (%+v, %v), want seq 1", sig, err)
	}
}

func TestHeartbeatRefreshesLastSeenAndPreservesJoinedAt(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.ParticipantTTL = 30 * time.Second
		cfg.EvictInterval = -1
		cfg.Now = clock.Now
	})
	defer relay.Close()

	p := relay.Heartbeat("room-hb", rtc.Participant{UserID: "alice", Name: "Alice"})
	joinedAt := p.JoinedAt

	// Repeatedly resubmit the previously returned Participant unchanged across multiple TTL intervals.
	for i := 1; i <= 4; i++ {
		clock.Advance(20 * time.Second)
		p = relay.Heartbeat("room-hb", p)
		if !p.LastSeenAt.Equal(clock.Now()) {
			t.Fatalf("step %d: LastSeenAt = %v, want %v", i, p.LastSeenAt, clock.Now())
		}
		if !p.JoinedAt.Equal(joinedAt) {
			t.Fatalf("step %d: JoinedAt mutated to %v, want %v", i, p.JoinedAt, joinedAt)
		}
		if relay.ParticipantCount("room-hb") != 1 {
			t.Fatalf("step %d: participant unexpectedly expired", i)
		}
	}

	// Passing an explicit past JoinedAt must not overwrite the active participant's JoinedAt.
	clock.Advance(10 * time.Second)
	p2 := relay.Heartbeat("room-hb", rtc.Participant{
		UserID:   "alice",
		JoinedAt: joinedAt.Add(-time.Hour),
	})
	if !p2.JoinedAt.Equal(joinedAt) {
		t.Fatalf("past JoinedAt overwrote active JoinedAt: got %v, want %v", p2.JoinedAt, joinedAt)
	}
}

func TestParticipantMetaOverlappingSlicesAndCycles(t *testing.T) {
	t.Parallel()

	relay := rtc.NewRelay(func(cfg *rtc.RelayConfig) {
		cfg.EvictInterval = -1
	})
	defer relay.Close()

	baseInts := []int{1, 2, 3}
	baseAny := []any{"a", "b", "c"}
	cyclic := map[string]any{"name": "loop"}
	cyclic["self"] = cyclic

	relay.Heartbeat("room-meta", rtc.Participant{
		UserID: "alice",
		Meta: map[string]any{
			"shortInts": baseInts[:1],
			"fullInts":  baseInts[:3],
			"shortAny":  baseAny[:1],
			"fullAny":   baseAny[:3],
			"cyclic":    cyclic,
		},
	})

	// Mutate caller's backing arrays after Heartbeat.
	baseInts[0] = 99
	baseAny[0] = "mutated"

	roster := relay.Participants("room-meta")
	if len(roster) != 1 {
		t.Fatalf("roster len = %d, want 1", len(roster))
	}
	meta := roster[0].Meta
	shortInts := meta["shortInts"].([]int)
	fullInts := meta["fullInts"].([]int)
	if len(shortInts) != 1 || shortInts[0] != 1 {
		t.Fatalf("shortInts = %v, want [1]", shortInts)
	}
	if len(fullInts) != 3 || fullInts[0] != 1 || fullInts[1] != 2 || fullInts[2] != 3 {
		t.Fatalf("fullInts = %v, want [1 2 3]", fullInts)
	}
	shortAny := meta["shortAny"].([]any)
	fullAny := meta["fullAny"].([]any)
	if len(shortAny) != 1 || shortAny[0] != "a" {
		t.Fatalf("shortAny = %v, want [a]", shortAny)
	}
	if len(fullAny) != 3 || fullAny[0] != "a" || fullAny[1] != "b" || fullAny[2] != "c" {
		t.Fatalf("fullAny = %v, want [a b c]", fullAny)
	}
}

func TestTURNCacheInvalidationAndReconfigureDuringInFlightFetch(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"invalidate", "reconfigure-disable-cache"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			started := make(chan struct{})
			release := make(chan struct{})
			var calls atomic.Int32

			cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n == 1 {
					close(started)
					<-release
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"iceServers":[{"urls":["turn:turn.cloudflare.com:3478"],"username":"u-%d","credential":"p"}]}`, n)
			}))
			defer cfMock.Close()

			clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
			client := rtc.NewTURNClient(rtc.TURNConfig{
				TokenID:    "tok",
				APIToken:   "sec",
				BaseURL:    cfMock.URL,
				TTLSeconds: 3600,
				CacheTTL:   time.Minute,
				Now:        clock.Now,
			})

			errCh := make(chan error, 1)
			go func() {
				_, err := client.GenerateICEServers(context.Background())
				errCh <- err
			}()

			<-started
			if mode == "invalidate" {
				client.InvalidateCache()
			} else {
				client.Reconfigure(rtc.TURNConfig{
					TokenID:    "tok",
					APIToken:   "sec",
					BaseURL:    cfMock.URL,
					TTLSeconds: 3600,
					CacheTTL:   -1,
					Now:        clock.Now,
				})
			}
			close(release)
			if err := <-errCh; err != nil {
				t.Fatalf("first fetch failed: %v", err)
			}

			res2, err := client.GenerateICEServers(context.Background())
			if err != nil {
				t.Fatalf("second fetch failed: %v", err)
			}
			if calls.Load() != 2 || res2.ICEServers[0].Username != "u-2" {
				t.Fatalf("stale response was cached after %s: calls=%d user=%s", mode, calls.Load(), res2.ICEServers[0].Username)
			}
		})
	}
}

type countingRoundTripper struct {
	base  http.RoundTripper
	count atomic.Int32
}

func (c *countingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	c.count.Add(1)
	return c.base.RoundTrip(req)
}

func TestTURNReconfigureRestoresDefaultHTTPClient(t *testing.T) {
	t.Parallel()

	cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"iceServers":[{"urls":["turn:turn.cloudflare.com:3478"],"username":"u","credential":"p"}]}`))
	}))
	defer cfMock.Close()

	rt := &countingRoundTripper{base: http.DefaultTransport}
	client := rtc.NewTURNClient(rtc.TURNConfig{
		TokenID:    "tok",
		APIToken:   "sec",
		BaseURL:    cfMock.URL,
		CacheTTL:   -1,
		HTTPClient: &http.Client{Transport: rt},
	})

	if _, err := client.GenerateICEServers(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rt.count.Load() != 1 {
		t.Fatalf("custom transport count = %d, want 1", rt.count.Load())
	}

	client.Reconfigure(rtc.TURNConfig{
		TokenID:    "tok",
		APIToken:   "sec",
		BaseURL:    cfMock.URL,
		CacheTTL:   -1,
		HTTPClient: nil, // must restore default client
	})
	if _, err := client.GenerateICEServers(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rt.count.Load() != 1 {
		t.Fatalf("custom transport was still invoked after Reconfigure(HTTPClient: nil): count = %d", rt.count.Load())
	}
}

func TestTURNFallbackDoesNotSwallowContextCancellation(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	unblock := make(chan struct{})
	var return502 atomic.Bool
	cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if return502.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		close(started)
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	}))
	defer cfMock.Close()
	defer close(unblock)

	client := rtc.NewTURNClient(rtc.TURNConfig{
		TokenID:         "tok",
		APIToken:        "sec",
		BaseURL:         cfMock.URL,
		FallbackOnError: true,
		CacheTTL:        -1,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := client.GenerateICEServers(ctx)
		errCh <- err
	}()
	<-started
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request with FallbackOnError got %v, want context.Canceled", err)
	}

	// Genuine upstream 502 still produces fallback.
	return502.Store(true)
	res, err := client.GenerateICEServers(context.Background())
	if err != nil || res.Source != "fallback" {
		t.Fatalf("502 with FallbackOnError got (%+v, %v), want fallback", res, err)
	}
}

func TestTURNMalformedICEServerResponsesRejectedAndNotCached(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		body string
	}{
		{"empty array", `{"iceServers":[]}`},
		{"empty object in array", `{"iceServers":[{}]}`},
		{"null in array", `{"iceServers":[null]}`},
		{"empty urls array", `{"iceServers":[{"urls":[]}]}`},
		{"empty string url", `{"iceServers":[{"urls":[""]}]}`},
		{"whitespace url", `{"iceServers":[{"urls":["   "]}]}`},
		{"mixed valid and invalid", `{"iceServers":[{"urls":["stun:stun.cloudflare.com:3478"]},{"urls":[]}]}`},
		{"single object missing urls", `{"iceServers":{"username":"u"}}`},
		{"single object empty url", `{"iceServers":{"urls":"   "}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var valid atomic.Bool
			cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if valid.Load() {
					_, _ = w.Write([]byte(`{"iceServers":[{"urls":["stun:stun.cloudflare.com:3478"]}]}`))
					return
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer cfMock.Close()

			client := rtc.NewTURNClient(rtc.TURNConfig{
				TokenID:  "tok",
				APIToken: "sec",
				BaseURL:  cfMock.URL,
				CacheTTL: time.Minute,
			})
			if res, err := client.GenerateICEServers(context.Background()); err == nil {
				t.Fatalf("expected error for %s, got %+v", tc.name, res)
			}
			// Verify invalid response was not cached.
			valid.Store(true)
			res, err := client.GenerateICEServers(context.Background())
			if err != nil || res.Source != "cloudflare" {
				t.Fatalf("subsequent valid fetch failed after %s: (%+v, %v)", tc.name, res, err)
			}
		})
	}
}

func TestTURNSlowResponseAlreadyExpiredNotReturned(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	cfMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clock.Advance(2 * time.Second)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"iceServers":[{"urls":["turn:turn.cloudflare.com:3478"],"username":"u","credential":"p"}]}`))
	}))
	defer cfMock.Close()

	client := rtc.NewTURNClient(rtc.TURNConfig{
		TokenID:    "tok",
		APIToken:   "sec",
		BaseURL:    cfMock.URL,
		TTLSeconds: 1,
		Now:        clock.Now,
	})
	if res, err := client.GenerateICEServers(context.Background()); !errors.Is(err, rtc.ErrTURNResponseExpired) {
		t.Fatalf("slow expired response got (%+v, %v), want ErrTURNResponseExpired", res, err)
	}

	// With FallbackOnError, expired response falls back instead of returning expired credentials.
	client.Reconfigure(rtc.TURNConfig{
		TokenID:         "tok",
		APIToken:        "sec",
		BaseURL:         cfMock.URL,
		TTLSeconds:      1,
		FallbackOnError: true,
		Now:             clock.Now,
	})
	res, err := client.GenerateICEServers(context.Background())
	if err != nil || res.Source != "fallback" {
		t.Fatalf("slow expired response with fallback got (%+v, %v), want fallback", res, err)
	}
}

func TestRelayReplayCursorResetAfterRestart(t *testing.T) {
	t.Parallel()

	relay1 := rtc.NewRelay(func(cfg *rtc.RelayConfig) { cfg.EvictInterval = -1 })
	defer relay1.Close()

	var lastSeq uint64
	for i := 0; i < 5; i++ {
		sig, err := relay1.SendSignal("room-r", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalICE})
		if err != nil {
			t.Fatal(err)
		}
		lastSeq = sig.Seq
	}

	// Simulate relay process restart with a fresh Relay instance.
	relay2 := rtc.NewRelay(func(cfg *rtc.RelayConfig) { cfg.EvictInterval = -1 })
	defer relay2.Close()

	s1, err := relay2.SendSignal("room-r", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalOffer})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := relay2.SendSignal("room-r", rtc.Signal{FromID: "alice", ToID: "bob", Kind: rtc.SignalICE})
	if err != nil {
		t.Fatal(err)
	}

	// Both PollSignals and TrySubscribe reset stale cursor > nextSeq consistently.
	polled := relay2.PollSignals("room-r", "bob", lastSeq)
	if len(polled) != 2 || polled[0].Seq != s1.Seq || polled[1].Seq != s2.Seq {
		t.Fatalf("PollSignals with stale cursor = %+v, want [%d, %d]", polled, s1.Seq, s2.Seq)
	}

	sub, err := relay2.TrySubscribe("room-r", "bob", lastSeq)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	got1 := <-sub.Signals()
	got2 := <-sub.Signals()
	if got1.Seq != s1.Seq || got2.Seq != s2.Seq {
		t.Fatalf("TrySubscribe backfill with stale cursor = [%d, %d], want [%d, %d]", got1.Seq, got2.Seq, s1.Seq, s2.Seq)
	}

	// Caught-up cursor (afterSeq == nextSeq) still returns 0 signals.
	if caughtUp := relay2.PollSignals("room-r", "bob", s2.Seq); len(caughtUp) != 0 {
		t.Fatalf("caught-up PollSignals = %+v, want empty", caughtUp)
	}
}

func TestServiceConfigReturnsDeepCopy(t *testing.T) {
	t.Parallel()

	svc := rtc.New(func(cfg *rtc.Config) {
		cfg.Relay.EvictInterval = -1
		cfg.TURN.FallbackServers = []rtc.ICEServer{
			{URLs: []string{"stun:stun.cloudflare.com:3478"}, Username: "orig"},
		}
	})
	defer svc.Close()

	cfg1 := svc.Config()
	cfg1.TURN.FallbackServers[0].URLs[0] = "mutated-url"
	cfg1.TURN.FallbackServers[0].Username = "mutated-user"

	cfg2 := svc.Config()
	if cfg2.TURN.FallbackServers[0].URLs[0] != "stun:stun.cloudflare.com:3478" || cfg2.TURN.FallbackServers[0].Username != "orig" {
		t.Fatalf("Service.Config() returned aliased FallbackServers: %+v", cfg2.TURN.FallbackServers)
	}
}
