package rtc

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.laravel.com/web"
)

// Default relay timing and capacity limits.
const (
	DefaultMaxSignalsPerRoom      = 256
	DefaultMaxPayloadBytes        = 256 * 1024 // 256 KiB
	DefaultMaxRooms               = 1000
	DefaultMaxParticipantsPerRoom = 64
	DefaultSignalTTL              = 2 * time.Hour // matches coworking-room.ts 2h prune window
	DefaultParticipantTTL         = 45 * time.Second
	DefaultEvictInterval          = 5 * time.Second
	DefaultKeepAlive              = 15 * time.Second
	DefaultWriteTimeout           = 15 * time.Second
	DefaultSubscriberBuffer       = 64
)

// SignalKind identifies a WebRTC signaling message type.
// Both "ice" (Tinkerer Club coworking router) and "ice-candidate" are accepted.
type SignalKind string

const (
	SignalOffer        SignalKind = "offer"
	SignalAnswer       SignalKind = "answer"
	SignalICE          SignalKind = "ice"
	SignalICECandidate SignalKind = "ice-candidate"
	SignalBye          SignalKind = "bye"
)

// IsValidSignalKind reports whether kind is a supported WebRTC signal kind.
func IsValidSignalKind(kind SignalKind) bool {
	switch kind {
	case SignalOffer, SignalAnswer, SignalICE, SignalICECandidate, SignalBye:
		return true
	default:
		return false
	}
}

// IsOfferer deterministically picks which peer initiates the WebRTC offer in
// a 1:1 call (matches coworking-room.ts: userId < partner.userId).
func IsOfferer(userID, partnerID string) bool {
	return userID != "" && partnerID != "" && userID < partnerID
}

// SDPInit matches the browser RTCSessionDescriptionInit payload shape.
type SDPInit struct {
	Type string `json:"type"` // "offer" or "answer"
	SDP  string `json:"sdp"`
}

// ICECandidateInit matches the browser RTCIceCandidateInit payload shape.
type ICECandidateInit struct {
	Candidate     string  `json:"candidate"`
	SDPMid        *string `json:"sdpMid,omitempty"`
	SDPMLineIndex *int    `json:"sdpMLineIndex,omitempty"`
}

// Signal represents one WebRTC signaling message in a room.
type Signal struct {
	Seq       uint64          `json:"seq"`
	ID        string          `json:"id"`
	RoomID    string          `json:"roomId"`
	FromID    string          `json:"fromId"`
	ToID      string          `json:"toId,omitempty"`
	Kind      SignalKind      `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"createdAt"`
}

// Participant represents an active peer inside an RTC room.
type Participant struct {
	UserID        string         `json:"userId"`
	Name          string         `json:"name,omitempty"`
	AvatarURL     string         `json:"avatarUrl,omitempty"`
	AudioEnabled  bool           `json:"audioEnabled"`
	VideoEnabled  bool           `json:"videoEnabled"`
	ScreenSharing bool           `json:"screenSharing"`
	JoinedAt      time.Time      `json:"joinedAt"`
	LastSeenAt    time.Time      `json:"lastSeenAt"`
	Meta          map[string]any `json:"meta,omitempty"`
}

// RelayConfig configures a [Relay].
type RelayConfig struct {
	MaxSignalsPerRoom int
	// MaxPayloadBytes caps each Signal.Payload in bytes. Zero defaults to
	// DefaultMaxPayloadBytes (256 KiB); negative disables the cap.
	MaxPayloadBytes int
	// MaxRooms caps active rooms. Values <= 0 default to DefaultMaxRooms (1000).
	MaxRooms int
	// MaxParticipantsPerRoom caps tracked participants per room.
	// Values <= 0 default to DefaultMaxParticipantsPerRoom (64).
	MaxParticipantsPerRoom int
	// MaxSubscribersPerRoom optionally caps active subscribers per room (0 = unlimited).
	MaxSubscribersPerRoom int
	SignalTTL             time.Duration
	ParticipantTTL        time.Duration
	// EvictInterval controls how frequently the background eviction goroutine
	// sweeps expired signals and participants. Set negative to disable the
	// background ticker (lazy eviction + EvictNow still apply).
	EvictInterval time.Duration
	KeepAlive     time.Duration
	// WriteTimeout is the per-frame write/flush deadline used by ServeSSE.
	// Zero defaults to DefaultWriteTimeout (15s); negative disables deadlines.
	WriteTimeout     time.Duration
	SubscriberBuffer int
	Now              func() time.Time
}

// DefaultRelayConfig returns a [RelayConfig] with sensible defaults.
func DefaultRelayConfig() RelayConfig {
	return RelayConfig{
		MaxSignalsPerRoom:      DefaultMaxSignalsPerRoom,
		MaxPayloadBytes:        DefaultMaxPayloadBytes,
		MaxRooms:               DefaultMaxRooms,
		MaxParticipantsPerRoom: DefaultMaxParticipantsPerRoom,
		SignalTTL:              DefaultSignalTTL,
		ParticipantTTL:         DefaultParticipantTTL,
		EvictInterval:          DefaultEvictInterval,
		KeepAlive:              DefaultKeepAlive,
		WriteTimeout:           DefaultWriteTimeout,
		SubscriberBuffer:       DefaultSubscriberBuffer,
	}
}

func normalizeRelayConfig(cfg RelayConfig) RelayConfig {
	if cfg.MaxSignalsPerRoom == 0 {
		cfg.MaxSignalsPerRoom = DefaultMaxSignalsPerRoom
	}
	if cfg.MaxPayloadBytes == 0 {
		cfg.MaxPayloadBytes = DefaultMaxPayloadBytes
	}
	if cfg.MaxRooms <= 0 {
		cfg.MaxRooms = DefaultMaxRooms
	}
	if cfg.MaxParticipantsPerRoom <= 0 {
		cfg.MaxParticipantsPerRoom = DefaultMaxParticipantsPerRoom
	}
	if cfg.SignalTTL == 0 {
		cfg.SignalTTL = DefaultSignalTTL
	}
	if cfg.ParticipantTTL == 0 {
		cfg.ParticipantTTL = DefaultParticipantTTL
	}
	if cfg.EvictInterval == 0 {
		cfg.EvictInterval = DefaultEvictInterval
	}
	if cfg.KeepAlive == 0 {
		cfg.KeepAlive = DefaultKeepAlive
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.SubscriberBuffer == 0 {
		cfg.SubscriberBuffer = DefaultSubscriberBuffer
	}
	return cfg
}

func sanitizeRelayConfig(cfg RelayConfig) RelayConfig {
	cfg = normalizeRelayConfig(cfg)
	if cfg.MaxSignalsPerRoom <= 0 {
		cfg.MaxSignalsPerRoom = DefaultMaxSignalsPerRoom
	}
	if cfg.SignalTTL <= 0 {
		cfg.SignalTTL = DefaultSignalTTL
	}
	if cfg.ParticipantTTL <= 0 {
		cfg.ParticipantTTL = DefaultParticipantTTL
	}
	if cfg.KeepAlive <= 0 {
		cfg.KeepAlive = DefaultKeepAlive
	}
	if cfg.SubscriberBuffer <= 0 {
		cfg.SubscriberBuffer = DefaultSubscriberBuffer
	}
	return cfg
}

func (c RelayConfig) validate() error {
	if c.MaxSignalsPerRoom <= 0 {
		return errors.New("rtc: MaxSignalsPerRoom must be positive")
	}
	if c.SignalTTL <= 0 {
		return errors.New("rtc: SignalTTL must be positive")
	}
	if c.ParticipantTTL <= 0 {
		return errors.New("rtc: ParticipantTTL must be positive")
	}
	if c.KeepAlive <= 0 {
		return errors.New("rtc: KeepAlive must be positive")
	}
	if c.SubscriberBuffer <= 0 {
		return errors.New("rtc: SubscriberBuffer must be positive")
	}
	return nil
}

// SignalSubscription delivers real-time signals for a user in a room.
type SignalSubscription struct {
	sub    *roomSubscriber
	cancel func()
}

// Signals returns a channel delivering matching signals in sequence order.
// The channel closes when the subscription is canceled, the room is closed, or
// the [Relay] is closed.
func (s *SignalSubscription) Signals() <-chan Signal {
	return s.sub.ch
}

// Close unsubscribes and closes the Signals channel.
func (s *SignalSubscription) Close() {
	s.cancel()
}

type roomSubscriber struct {
	id     uint64
	userID string
	ch     chan Signal

	mu     sync.Mutex
	closed bool
}

func (s *roomSubscriber) send(sig Signal) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	select {
	case s.ch <- sig:
		return true
	default:
		// Consumer fell behind its signaling buffer: close the subscription so
		// SSE clients auto-reconnect with Last-Event-ID and backfill missed
		// offers/answers cleanly from the ring buffer instead of silently
		// dropping signaling messages.
		s.closed = true
		close(s.ch)
		return false
	}
}

func (s *roomSubscriber) close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
	s.mu.Unlock()
}

func (s *roomSubscriber) isClosed() bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed
}

type roomState struct {
	signals      []Signal
	participants map[string]*Participant
	subscribers  map[uint64]*roomSubscriber
}

func newRoomState() *roomState {
	return &roomState{
		participants: make(map[string]*Participant),
		subscribers:  make(map[uint64]*roomSubscriber),
	}
}

// Relay is a concurrency-safe, in-memory WebRTC signaling relay with bounded
// per-room ring buffers, monotonic sequence IDs, SSE fanout, and participant
// heartbeat tracking.
type Relay struct {
	mu        sync.RWMutex
	cfg       RelayConfig
	rooms     map[string]*roomState
	nextSeq   uint64
	nextSubID uint64
	closed    bool

	loopMu   sync.Mutex
	loopStop chan struct{}
	loopDone chan struct{}
	loopInt  time.Duration
}

// TryNewRelay creates a [Relay] after normalizing and validating configuration,
// returning an error if any required-positive setting is invalid.
// Call [Relay.Close] when finished.
func TryNewRelay(configure ...func(*RelayConfig)) (*Relay, error) {
	cfg := DefaultRelayConfig()
	for _, fn := range configure {
		if fn != nil {
			fn(&cfg)
		}
	}
	cfg = normalizeRelayConfig(cfg)
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return newRelayFromConfig(cfg), nil
}

// NewRelay creates a [Relay] and starts its background TTL eviction goroutine
// (unless EvictInterval < 0). Invalid negative values for required-positive
// settings fall back to their defaults; use [TryNewRelay] to reject invalid
// configurations explicitly. Call [Relay.Close] when finished.
func NewRelay(configure ...func(*RelayConfig)) *Relay {
	cfg := DefaultRelayConfig()
	for _, fn := range configure {
		if fn != nil {
			fn(&cfg)
		}
	}
	cfg = sanitizeRelayConfig(cfg)
	return newRelayFromConfig(cfg)
}

func newRelayFromConfig(cfg RelayConfig) *Relay {
	r := &Relay{
		cfg:   cfg,
		rooms: make(map[string]*roomState),
	}
	if cfg.EvictInterval > 0 {
		r.startEvictLoop(cfg.EvictInterval)
	}
	return r
}

func (r *Relay) reconfigure(cfg RelayConfig) {
	r.mu.Lock()
	closed := r.closed
	r.cfg = sanitizeRelayConfig(cfg)
	interval := r.cfg.EvictInterval
	r.mu.Unlock()

	if !closed {
		if interval > 0 {
			r.startEvictLoop(interval)
		} else {
			r.stopEvictLoop()
		}
	}
}

// Close stops the background eviction goroutine and closes all active
// subscriptions across all rooms. Safe to call multiple times.
func (r *Relay) Close() error {
	r.mu.Lock()
	alreadyClosed := r.closed
	r.closed = true
	var subs []*roomSubscriber
	if !alreadyClosed {
		for _, rm := range r.rooms {
			for id, sub := range rm.subscribers {
				subs = append(subs, sub)
				delete(rm.subscribers, id)
			}
		}
	}
	r.mu.Unlock()

	r.stopEvictLoop()

	for _, sub := range subs {
		sub.close()
	}
	return nil
}

func (r *Relay) isClosed() bool {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	return closed
}

func (r *Relay) startEvictLoop(interval time.Duration) {
	r.loopMu.Lock()
	defer r.loopMu.Unlock()

	if r.isClosed() {
		return
	}

	if r.loopStop != nil {
		if r.loopInt == interval {
			return
		}
		stop := r.loopStop
		done := r.loopDone
		r.loopStop = nil
		r.loopDone = nil
		close(stop)
		<-done
	}

	if r.isClosed() {
		return
	}

	stop := make(chan struct{})
	done := make(chan struct{})
	r.loopStop = stop
	r.loopDone = done
	r.loopInt = interval

	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				r.EvictNow()
			}
		}
	}()
}

func (r *Relay) stopEvictLoop() {
	r.loopMu.Lock()
	stop := r.loopStop
	done := r.loopDone
	r.loopStop = nil
	r.loopDone = nil
	r.loopInt = 0
	r.loopMu.Unlock()

	if stop != nil {
		close(stop)
		<-done
	}
}

func (r *Relay) nowLocked() time.Time {
	if r.cfg.Now != nil {
		return r.cfg.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *Relay) getOrCreateRoomLocked(roomID string, now time.Time) (*roomState, bool) {
	rm := r.rooms[roomID]
	if rm != nil {
		return rm, true
	}
	if r.cfg.MaxRooms > 0 && len(r.rooms) >= r.cfg.MaxRooms {
		r.evictLocked(now)
		if len(r.rooms) >= r.cfg.MaxRooms {
			return nil, false
		}
	}
	rm = newRoomState()
	r.rooms[roomID] = rm
	return rm, true
}

// SendSignal appends a signaling message to roomID's bounded ring buffer,
// assigns a monotonic Seq, and immediately delivers it to matching
// real-time subscribers. If sig.ToID is empty, the signal is broadcast to all
// other participants in roomID.
func (r *Relay) SendSignal(roomID string, sig Signal) (Signal, error) {
	if roomID == "" {
		return Signal{}, ErrRoomRequired
	}
	if sig.FromID == "" {
		return Signal{}, ErrUserRequired
	}
	if sig.ToID != "" && sig.FromID == sig.ToID {
		return Signal{}, ErrSelfSignal
	}
	if !IsValidSignalKind(sig.Kind) {
		return Signal{}, fmt.Errorf("%w: %q", ErrInvalidSignalKind, sig.Kind)
	}
	if len(sig.Payload) > 0 && !json.Valid(sig.Payload) {
		return Signal{}, ErrInvalidPayload
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return Signal{}, ErrRelayClosed
	}
	if r.cfg.MaxPayloadBytes > 0 && len(sig.Payload) > r.cfg.MaxPayloadBytes {
		return Signal{}, ErrPayloadTooLarge
	}

	now := r.nowLocked()
	if !sig.CreatedAt.IsZero() && sig.CreatedAt.UTC().Before(now.Add(-r.cfg.SignalTTL)) {
		return Signal{}, ErrSignalExpired
	}

	rm, ok := r.getOrCreateRoomLocked(roomID, now)
	if !ok {
		return Signal{}, ErrLimitExceeded
	}
	r.pruneRoomSignalsLocked(rm, now)

	r.nextSeq++
	sig.Seq = r.nextSeq
	sig.RoomID = roomID
	if sig.ID == "" {
		sig.ID = fmt.Sprintf("%s:%d", roomID, sig.Seq)
	}
	if sig.CreatedAt.IsZero() {
		sig.CreatedAt = now
	} else {
		sig.CreatedAt = sig.CreatedAt.UTC()
		if sig.CreatedAt.After(now) {
			sig.CreatedAt = now
		}
	}
	if len(sig.Payload) == 0 {
		sig.Payload = json.RawMessage("{}")
	} else {
		sig.Payload = slices.Clone(sig.Payload)
	}

	maxSignals := r.cfg.MaxSignalsPerRoom
	if maxSignals <= 0 {
		maxSignals = DefaultMaxSignalsPerRoom
	}
	if len(rm.signals) >= maxSignals {
		// Drop oldest signal(s) to keep ring buffer strictly bounded and clear tail references.
		drop := len(rm.signals) - maxSignals + 1
		oldLen := len(rm.signals)
		kept := copy(rm.signals, rm.signals[drop:])
		clear(rm.signals[kept:oldLen])
		rm.signals = rm.signals[:kept]
	}
	rm.signals = append(rm.signals, sig)

	for id, sub := range rm.subscribers {
		if sub.isClosed() {
			delete(rm.subscribers, id)
			continue
		}
		if matchesRecipient(sig, sub.userID) {
			if !sub.send(cloneSignal(sig)) {
				delete(rm.subscribers, id)
			}
		}
	}

	return cloneSignal(sig), nil
}

// PollSignals returns all non-expired signals in roomID with Seq > afterSeq
// directed to recipientUserID (or broadcast by another peer), ordered by Seq
// ascending.
func (r *Relay) PollSignals(roomID, recipientUserID string, afterSeq uint64) []Signal {
	if roomID == "" || recipientUserID == "" {
		return []Signal{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	rm := r.rooms[roomID]
	if rm == nil {
		return []Signal{}
	}
	if afterSeq > r.nextSeq {
		afterSeq = 0
	}
	cutoff := r.nowLocked().Add(-r.cfg.SignalTTL)
	out := make([]Signal, 0)
	for _, sig := range rm.signals {
		if sig.Seq <= afterSeq {
			continue
		}
		if sig.CreatedAt.Before(cutoff) {
			continue
		}
		if matchesRecipient(sig, recipientUserID) {
			out = append(out, cloneSignal(sig))
		}
	}
	return out
}

// PollSignalsSince returns non-expired signals in roomID created strictly after
// afterTime for recipientUserID (matching coworking.pollSignals afterCreatedAt).
func (r *Relay) PollSignalsSince(roomID, recipientUserID string, afterTime time.Time) []Signal {
	if roomID == "" || recipientUserID == "" {
		return []Signal{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	rm := r.rooms[roomID]
	if rm == nil {
		return []Signal{}
	}
	cutoff := r.nowLocked().Add(-r.cfg.SignalTTL)
	out := make([]Signal, 0)
	for _, sig := range rm.signals {
		if sig.CreatedAt.Before(cutoff) {
			continue
		}
		if !afterTime.IsZero() && !sig.CreatedAt.After(afterTime) {
			continue
		}
		if matchesRecipient(sig, recipientUserID) {
			out = append(out, cloneSignal(sig))
		}
	}
	return out
}

// TrySubscribe attaches a live signal listener for userID in roomID, returning
// an error if the arguments are invalid, the relay is closed, or room /
// subscriber capacity limits are exceeded. Any buffered non-expired signals
// with Seq > afterSeq are enqueued immediately in sequence order before live
// signals arrive. If afterSeq exceeds the relay's current sequence counter
// (for example after a relay restart), the replay cursor resets to 0.
func (r *Relay) TrySubscribe(roomID, userID string, afterSeq uint64) (*SignalSubscription, error) {
	if roomID == "" {
		return nil, ErrRoomRequired
	}
	if userID == "" {
		return nil, ErrUserRequired
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, ErrRelayClosed
	}

	now := r.nowLocked()
	rm, ok := r.getOrCreateRoomLocked(roomID, now)
	if !ok {
		r.mu.Unlock()
		return nil, ErrLimitExceeded
	}
	pruneClosedSubscribersLocked(rm)
	if r.cfg.MaxSubscribersPerRoom > 0 && len(rm.subscribers) >= r.cfg.MaxSubscribersPerRoom {
		r.cleanupEmptyRoomLocked(roomID, rm)
		r.mu.Unlock()
		return nil, ErrLimitExceeded
	}
	r.pruneRoomSignalsLocked(rm, now)

	if afterSeq > r.nextSeq {
		afterSeq = 0
	}

	var backfill []Signal
	for _, sig := range rm.signals {
		if sig.Seq > afterSeq && matchesRecipient(sig, userID) {
			backfill = append(backfill, cloneSignal(sig))
		}
	}

	subBuf := r.cfg.SubscriberBuffer
	if subBuf <= 0 {
		subBuf = DefaultSubscriberBuffer
	}
	bufSize := max(subBuf, len(backfill)+8)
	r.nextSubID++
	sub := &roomSubscriber{
		id:     r.nextSubID,
		userID: userID,
		ch:     make(chan Signal, bufSize),
	}
	for _, sig := range backfill {
		sub.ch <- sig
	}
	rm.subscribers[sub.id] = sub
	r.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			r.mu.Lock()
			if rm, ok := r.rooms[roomID]; ok {
				delete(rm.subscribers, sub.id)
				r.cleanupEmptyRoomLocked(roomID, rm)
			}
			r.mu.Unlock()
			sub.close()
		})
	}
	return &SignalSubscription{sub: sub, cancel: cancel}, nil
}

// Subscribe attaches a live signal listener for userID in roomID. Any buffered
// non-expired signals with Seq > afterSeq are enqueued immediately in sequence
// order before live signals arrive. On failure it returns an already-closed
// subscription; use [Relay.TrySubscribe] to inspect subscription errors.
func (r *Relay) Subscribe(roomID, userID string, afterSeq uint64) *SignalSubscription {
	sub, err := r.TrySubscribe(roomID, userID, afterSeq)
	if err != nil {
		closed := &roomSubscriber{userID: userID, ch: make(chan Signal)}
		closed.close()
		return &SignalSubscription{sub: closed, cancel: func() {}}
	}
	return sub
}

func subscriptionErrorStatus(err error) int {
	switch {
	case errors.Is(err, ErrRoomRequired), errors.Is(err, ErrUserRequired):
		return http.StatusBadRequest
	case errors.Is(err, ErrLimitExceeded):
		return http.StatusTooManyRequests
	case errors.Is(err, ErrRelayClosed):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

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

// ServeSSE serves a standard net/http Server-Sent Events stream of signaling
// messages for userID in roomID, starting after the request's valid
// Last-Event-ID header (if present) or afterSeq. Each event carries `id: <seq>`,
// `event: signal`, and the JSON-encoded [Signal].
func (r *Relay) ServeSSE(w http.ResponseWriter, req *http.Request, roomID, userID string, afterSeq uint64) {
	if req != nil {
		if hdrSeq, ok := parseSeqValue(req.Header.Get("Last-Event-ID")); ok {
			afterSeq = hdrSeq
		}
	}
	sub, err := r.TrySubscribe(roomID, userID, afterSeq)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(subscriptionErrorStatus(err))
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	defer sub.Close()

	r.mu.RLock()
	keepAlive := r.cfg.KeepAlive
	writeTimeout := r.cfg.WriteTimeout
	r.mu.RUnlock()
	if keepAlive <= 0 {
		keepAlive = DefaultKeepAlive
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	if err := setSSEWriteDeadline(rc, writeTimeout); err != nil {
		return
	}
	if err := rc.Flush(); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return
	}
	clearSSEWriteDeadline(rc, writeTimeout)

	ticker := time.NewTicker(keepAlive)
	defer ticker.Stop()

	ctx := context.Background()
	if req != nil {
		ctx = req.Context()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case sig, ok := <-sub.Signals():
			if !ok {
				return
			}
			data, err := json.Marshal(sig)
			if err != nil {
				return
			}
			if err := setSSEWriteDeadline(rc, writeTimeout); err != nil {
				return
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: signal\ndata: %s\n\n", sig.Seq, data); err != nil {
				return
			}
			if err := rc.Flush(); err != nil && !errors.Is(err, errors.ErrUnsupported) {
				return
			}
			clearSSEWriteDeadline(rc, writeTimeout)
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

// Stream returns a Laravel SSE [*web.Response] delivering real-time signals
// for userID in roomID starting after the request's valid Last-Event-ID header
// (if present) or afterSeq.
func (r *Relay) Stream(req *web.Request, roomID, userID string, afterSeq uint64) *web.Response {
	if req != nil && req.Request != nil {
		if hdrSeq, ok := parseSeqValue(req.Header.Get("Last-Event-ID")); ok {
			afterSeq = hdrSeq
		}
	}
	sub, err := r.TrySubscribe(roomID, userID, afterSeq)
	if err != nil {
		return web.JSON(map[string]string{
			"error": err.Error(),
		}).WithHeader("Cache-Control", "no-store").WithStatus(subscriptionErrorStatus(err))
	}

	r.mu.RLock()
	keepAlive := r.cfg.KeepAlive
	r.mu.RUnlock()
	if keepAlive <= 0 {
		keepAlive = DefaultKeepAlive
	}

	ctx := context.Background()
	if req != nil && req.Request != nil {
		ctx = req.Context()
	}
	stopCancel := context.AfterFunc(ctx, sub.Close)

	return web.EventStream{
		KeepAlive:       keepAlive,
		WithoutEndEvent: true,
		Stream: func(send func(web.Event) error) error {
			defer func() {
				stopCancel()
				sub.Close()
			}()

			for {
				select {
				case <-ctx.Done():
					return nil
				case sig, ok := <-sub.Signals():
					if !ok {
						return nil
					}
					if err := send(web.Event{
						ID:   strconv.FormatUint(sig.Seq, 10),
						Name: "signal",
						Data: sig,
					}); err != nil {
						return err
					}
				}
			}
		},
	}.Response()
}

// Heartbeat records or refreshes participant's presence inside roomID,
// preserving JoinedAt across subsequent active heartbeats.
func (r *Relay) Heartbeat(roomID string, participant Participant) Participant {
	if roomID == "" || participant.UserID == "" {
		return Participant{}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return Participant{}
	}

	now := r.nowLocked()
	rm, ok := r.getOrCreateRoomLocked(roomID, now)
	if !ok {
		return Participant{}
	}
	r.pruneParticipantsLocked(rm, now)

	participant.LastSeenAt = now

	if existing, ok := rm.participants[participant.UserID]; ok {
		participant.JoinedAt = existing.JoinedAt
		if participant.Name == "" {
			participant.Name = existing.Name
		}
		if participant.AvatarURL == "" {
			participant.AvatarURL = existing.AvatarURL
		}
	} else {
		if r.cfg.MaxParticipantsPerRoom > 0 && len(rm.participants) >= r.cfg.MaxParticipantsPerRoom {
			r.cleanupEmptyRoomLocked(roomID, rm)
			return Participant{}
		}
		participant.JoinedAt = now
	}

	stored := cloneParticipant(participant)
	rm.participants[participant.UserID] = &stored
	return cloneParticipant(stored)
}

// Leave removes userID from roomID's active participant roster. Returns true
// if the user was present.
func (r *Relay) Leave(roomID, userID string) bool {
	if roomID == "" || userID == "" {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	rm := r.rooms[roomID]
	if rm == nil {
		return false
	}
	if _, ok := rm.participants[userID]; !ok {
		return false
	}
	delete(rm.participants, userID)
	r.cleanupEmptyRoomLocked(roomID, rm)
	return true
}

// Participants returns all non-expired participants in roomID, sorted by
// JoinedAt ascending then UserID.
func (r *Relay) Participants(roomID string) []Participant {
	if roomID == "" {
		return []Participant{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	rm := r.rooms[roomID]
	if rm == nil {
		return []Participant{}
	}
	cutoff := r.nowLocked().Add(-r.cfg.ParticipantTTL)
	out := make([]Participant, 0, len(rm.participants))
	for _, p := range rm.participants {
		if p.LastSeenAt.Before(cutoff) {
			continue
		}
		out = append(out, cloneParticipant(*p))
	}
	slices.SortFunc(out, func(a, b Participant) int {
		if c := a.JoinedAt.Compare(b.JoinedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.UserID, b.UserID)
	})
	return out
}

// ParticipantCount returns the number of active (non-expired) participants in roomID.
func (r *Relay) ParticipantCount(roomID string) int {
	return len(r.Participants(roomID))
}

// RoomCount returns the number of rooms currently tracked by the relay.
func (r *Relay) RoomCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.rooms)
}

// CloseRoom removes roomID and closes all active subscriptions on that room.
func (r *Relay) CloseRoom(roomID string) {
	if roomID == "" {
		return
	}
	r.mu.Lock()
	rm := r.rooms[roomID]
	delete(r.rooms, roomID)
	var subs []*roomSubscriber
	if rm != nil {
		for id, sub := range rm.subscribers {
			subs = append(subs, sub)
			delete(rm.subscribers, id)
		}
	}
	r.mu.Unlock()

	for _, sub := range subs {
		sub.close()
	}
}

// EvictNow prunes expired signals, expired participants, and empty idle rooms.
func (r *Relay) EvictNow() (evictedSignals, evictedParticipants int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, 0
	}

	return r.evictLocked(r.nowLocked())
}

func (r *Relay) evictLocked(now time.Time) (evictedSignals, evictedParticipants int) {
	for roomID, rm := range r.rooms {
		evictedSignals += r.pruneRoomSignalsLocked(rm, now)
		evictedParticipants += r.pruneParticipantsLocked(rm, now)
		pruneClosedSubscribersLocked(rm)
		r.cleanupEmptyRoomLocked(roomID, rm)
	}
	return evictedSignals, evictedParticipants
}

func (r *Relay) pruneParticipantsLocked(rm *roomState, now time.Time) int {
	if len(rm.participants) == 0 {
		return 0
	}
	cutoff := now.Add(-r.cfg.ParticipantTTL)
	removed := 0
	for uid, p := range rm.participants {
		if p.LastSeenAt.Before(cutoff) {
			delete(rm.participants, uid)
			removed++
		}
	}
	return removed
}

func pruneClosedSubscribersLocked(rm *roomState) {
	for id, sub := range rm.subscribers {
		if sub.isClosed() {
			delete(rm.subscribers, id)
		}
	}
}

func (r *Relay) pruneRoomSignalsLocked(rm *roomState, now time.Time) int {
	if len(rm.signals) == 0 {
		return 0
	}
	cutoff := now.Add(-r.cfg.SignalTTL)
	keep := rm.signals[:0]
	evicted := 0
	for _, sig := range rm.signals {
		if sig.CreatedAt.Before(cutoff) {
			evicted++
			continue
		}
		keep = append(keep, sig)
	}
	clear(rm.signals[len(keep):])
	rm.signals = keep
	return evicted
}

func (r *Relay) cleanupEmptyRoomLocked(roomID string, rm *roomState) {
	if len(rm.signals) == 0 && len(rm.participants) == 0 && len(rm.subscribers) == 0 {
		delete(r.rooms, roomID)
	}
}

func matchesRecipient(sig Signal, userID string) bool {
	if sig.ToID != "" {
		return sig.ToID == userID
	}
	return sig.FromID != userID
}

func cloneSignal(sig Signal) Signal {
	if sig.Payload != nil {
		sig.Payload = slices.Clone(sig.Payload)
	}
	return sig
}

func cloneParticipant(p Participant) Participant {
	if p.Meta != nil {
		p.Meta = cloneMetaMap(p.Meta, nil)
	}
	return p
}

type cloneIdentity struct {
	typ reflect.Type
	ptr uintptr
	len int
}

func cloneMetaMap(src map[string]any, seen map[cloneIdentity]any) map[string]any {
	if src == nil {
		return nil
	}
	rv := reflect.ValueOf(src)
	key := cloneIdentity{typ: rv.Type(), ptr: rv.Pointer(), len: -1}
	if seen == nil {
		seen = make(map[cloneIdentity]any)
	} else if existing, ok := seen[key]; ok {
		if cm, ok := existing.(map[string]any); ok {
			return cm
		}
	}
	dst := make(map[string]any, len(src))
	seen[key] = dst
	for k, v := range src {
		dst[k] = cloneMetaValue(v, seen)
	}
	return dst
}

func cloneMetaValue(v any, seen map[cloneIdentity]any) any {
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
		key := cloneIdentity{typ: rv.Type(), ptr: ptr, len: len(x)}
		if ptr != 0 && len(x) > 0 {
			if existing, ok := seen[key]; ok {
				return existing
			}
		}
		out := make([]any, len(x))
		if ptr != 0 && len(x) > 0 {
			seen[key] = out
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
		key := cloneIdentity{typ: rv.Type(), ptr: ptr, len: rv.Len()}
		if ptr != 0 && rv.Len() > 0 {
			if existing, ok := seen[key]; ok {
				return existing
			}
		}
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		if ptr != 0 && rv.Len() > 0 {
			seen[key] = cp.Interface()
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
		key := cloneIdentity{typ: rv.Type(), ptr: ptr, len: -1}
		if ptr != 0 {
			if existing, ok := seen[key]; ok {
				return existing
			}
		}
		cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		if ptr != 0 {
			seen[key] = cp.Interface()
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
