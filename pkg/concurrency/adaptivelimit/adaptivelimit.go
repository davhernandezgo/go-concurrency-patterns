package adaptivelimit

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrLimitExceeded is returned when the concurrency limit is reached and no slots are available.
	ErrLimitExceeded = errors.New("adaptivelimit: concurrency limit exceeded")

	// ErrLimiterClosed is returned when an operation is attempted on a closed limiter.
	ErrLimiterClosed = errors.New("adaptivelimit: limiter is closed")
)

// Sample encapsulates an observed latency and execution outcome for algorithm adjustment.
type Sample struct {
	RTT        time.Duration
	InFlight   int
	MinRTT     time.Duration
	HasDropped bool
}

// Algorithm defines the strategy interface for dynamically computing concurrency limits.
type Algorithm interface {
	// Name returns the identifier of the algorithm (e.g. "vegas", "gradient2").
	Name() string

	// Update calculates the next concurrency limit given the sample RTT, min RTT, and in-flight count.
	Update(sample Sample, currentLimit float64) float64
}

// VegasAlgorithm implements TCP Vegas congestion avoidance adapted for microservice concurrency.
// It compares observed RTT against the minimum baseline RTT to detect queueing delay.
type VegasAlgorithm struct {
	Alpha          float64 // Queue size threshold below which limit increases (default: 3.0)
	Beta           float64 // Queue size threshold above which limit decreases (default: 6.0)
	StepSize       float64 // Step size for limit adjustments (default: 1.0)
	MinLimit       float64 // Minimum concurrency limit allowed (default: 1.0)
	MaxLimit       float64 // Maximum concurrency limit allowed (default: 500.0)
	DecreaseFactor float64 // Multiplicative decrease factor on explicit drop/timeout (default: 0.8)
}

// NewVegasAlgorithm constructs a Vegas algorithm with sensible production defaults.
func NewVegasAlgorithm(opts ...func(*VegasAlgorithm)) *VegasAlgorithm {
	v := &VegasAlgorithm{
		Alpha:          3.0,
		Beta:           6.0,
		StepSize:       1.0,
		MinLimit:       1.0,
		MaxLimit:       500.0,
		DecreaseFactor: 0.8,
	}
	for _, opt := range opts {
		opt(v)
	}
	return v
}

func (v *VegasAlgorithm) Name() string {
	return "vegas"
}

func (v *VegasAlgorithm) Update(sample Sample, currentLimit float64) float64 {
	if sample.HasDropped {
		newLimit := currentLimit * v.DecreaseFactor
		return clamp(newLimit, v.MinLimit, v.MaxLimit)
	}

	if sample.MinRTT <= 0 || sample.RTT <= 0 {
		return currentLimit
	}

	rttSec := sample.RTT.Seconds()
	minRttSec := sample.MinRTT.Seconds()

	if rttSec <= minRttSec {
		newLimit := currentLimit + v.StepSize
		return clamp(newLimit, v.MinLimit, v.MaxLimit)
	}

	// queueSize = currentLimit * (1 - minRTT / rtt)
	queueSize := currentLimit * (1.0 - minRttSec/rttSec)

	var newLimit float64
	if queueSize < v.Alpha {
		newLimit = currentLimit + v.StepSize
	} else if queueSize > v.Beta {
		newLimit = currentLimit - v.StepSize
	} else {
		newLimit = currentLimit
	}

	return clamp(newLimit, v.MinLimit, v.MaxLimit)
}

// GradientAlgorithm implements Netflix's Gradient2 concurrency limit algorithm.
// It computes a latency ratio (gradient) and dynamically throttles when latency exceeds tolerance.
type GradientAlgorithm struct {
	RttTolerance float64 // Multiplier over minRTT before throttling begins (default: 1.5)
	Smoothing    float64 // Exponential moving average weight for smoothing (default: 0.2)
	MinLimit     float64 // Minimum concurrency limit allowed (default: 1.0)
	MaxLimit     float64 // Maximum concurrency limit allowed (default: 500.0)
	MinGradient  float64 // Floor for gradient to avoid overly drastic collapse (default: 0.5)
	MaxGradient  float64 // Ceiling for gradient (default: 1.0)
}

// NewGradientAlgorithm constructs a Gradient2 algorithm with production defaults.
func NewGradientAlgorithm(opts ...func(*GradientAlgorithm)) *GradientAlgorithm {
	g := &GradientAlgorithm{
		RttTolerance: 1.5,
		Smoothing:    0.2,
		MinLimit:     1.0,
		MaxLimit:     500.0,
		MinGradient:  0.5,
		MaxGradient:  1.0,
	}
	for _, opt := range opts {
		opt(g)
	}
	return g
}

func (g *GradientAlgorithm) Name() string {
	return "gradient2"
}

func (g *GradientAlgorithm) Update(sample Sample, currentLimit float64) float64 {
	if sample.HasDropped {
		newLimit := currentLimit * 0.8
		return clamp(newLimit, g.MinLimit, g.MaxLimit)
	}

	if sample.MinRTT <= 0 || sample.RTT <= 0 {
		return currentLimit
	}

	rttSec := sample.RTT.Seconds()
	minRttSec := sample.MinRTT.Seconds()

	// gradient = (minRTT * tolerance) / rtt
	gradient := (minRttSec * g.RttTolerance) / rttSec
	if gradient < g.MinGradient {
		gradient = g.MinGradient
	} else if gradient > g.MaxGradient {
		gradient = g.MaxGradient
	}

	headroom := math.Sqrt(currentLimit)
	targetLimit := currentLimit*gradient + headroom

	// EMA smoothing: newLimit = currentLimit * (1 - smoothing) + targetLimit * smoothing
	newLimit := currentLimit*(1.0-g.Smoothing) + targetLimit*g.Smoothing
	return clamp(newLimit, g.MinLimit, g.MaxLimit)
}

func clamp(val, min, max float64) float64 {
	if val < min {
		return min
	}
	if val > max {
		return max
	}
	return val
}

// windowedMinRTT tracks the minimum observed RTT across rolling epoch windows,
// ensuring the baseline can adapt to permanent latency shifts.
type windowedMinRTT struct {
	windowDuration time.Duration
	minSamples     int

	currentMin   time.Duration
	candidateMin time.Duration
	sampleCount  int
	lastRotated  time.Time
}

func newWindowedMinRTT(windowDuration time.Duration, minSamples int) *windowedMinRTT {
	if windowDuration <= 0 {
		windowDuration = 30 * time.Second
	}
	if minSamples <= 0 {
		minSamples = 20
	}
	return &windowedMinRTT{
		windowDuration: windowDuration,
		minSamples:     minSamples,
		lastRotated:    time.Now(),
	}
}

func (w *windowedMinRTT) Observe(rtt time.Duration) time.Duration {
	now := time.Now()
	w.sampleCount++

	if w.currentMin == 0 || rtt < w.currentMin {
		w.currentMin = rtt
	}

	if w.candidateMin == 0 || rtt < w.candidateMin {
		w.candidateMin = rtt
	}

	if now.Sub(w.lastRotated) >= w.windowDuration && w.sampleCount >= w.minSamples {
		w.currentMin = w.candidateMin
		w.candidateMin = 0
		w.sampleCount = 0
		w.lastRotated = now
	}

	return w.currentMin
}

func (w *windowedMinRTT) Get() time.Duration {
	return w.currentMin
}

// Token represents an acquired concurrency slot that must be released upon task completion.
type Token interface {
	// OnSuccess records successful completion and provides latency feedback to the algorithm.
	OnSuccess()

	// OnError records failure, adjusting limit if the error is treated as a drop or timeout.
	OnError(err error)

	// OnIgnore releases the concurrency permit without skewing latency calculations.
	OnIgnore()

	// InFlight returns the number of active requests at acquisition time.
	InFlight() int

	// EstimatedLimit returns the concurrency limit snapshot at acquisition time.
	EstimatedLimit() float64
}

type tokenImpl struct {
	limiter   *Limiter
	startTime time.Time
	once      sync.Once
	inFlight  int
	limit     float64
}

func (t *tokenImpl) InFlight() int {
	return t.inFlight
}

func (t *tokenImpl) EstimatedLimit() float64 {
	return t.limit
}

func (t *tokenImpl) OnSuccess() {
	t.once.Do(func() {
		duration := time.Since(t.startTime)
		t.limiter.release(duration, false, false)
	})
}

func (t *tokenImpl) OnError(err error) {
	t.once.Do(func() {
		duration := time.Since(t.startTime)
		hasDropped := err != nil
		t.limiter.release(duration, true, hasDropped)
	})
}

func (t *tokenImpl) OnIgnore() {
	t.once.Do(func() {
		t.limiter.release(0, false, false, true)
	})
}

// Config configures the behavior and parameters of an adaptive limiter.
type Config struct {
	InitialLimit      float64
	MinLimit          float64
	MaxLimit          float64
	Algorithm         Algorithm
	MinWindowDuration time.Duration
	MinWindowSamples  int
	QueueCapacity     int
	QueueTimeout      time.Duration
}

// Option configures an adaptive Limiter.
type Option func(*Config)

// WithInitialLimit sets the starting concurrency limit.
func WithInitialLimit(limit float64) Option {
	return func(c *Config) {
		if limit > 0 {
			c.InitialLimit = limit
		}
	}
}

// WithLimitBounds sets the absolute lower and upper limits.
func WithLimitBounds(min, max float64) Option {
	return func(c *Config) {
		if min > 0 {
			c.MinLimit = min
		}
		if max >= min {
			c.MaxLimit = max
		}
	}
}

// WithAlgorithm selects the limit adjustment algorithm (Vegas or Gradient).
func WithAlgorithm(algo Algorithm) Option {
	return func(c *Config) {
		if algo != nil {
			c.Algorithm = algo
		}
	}
}

// WithMinWindow configures the minimum RTT tracking window and sample count.
func WithMinWindow(duration time.Duration, minSamples int) Option {
	return func(c *Config) {
		if duration > 0 {
			c.MinWindowDuration = duration
		}
		if minSamples > 0 {
			c.MinWindowSamples = minSamples
		}
	}
}

// WithQueue enables permit queueing with capacity and timeout.
func WithQueue(capacity int, timeout time.Duration) Option {
	return func(c *Config) {
		if capacity >= 0 {
			c.QueueCapacity = capacity
		}
		if timeout >= 0 {
			c.QueueTimeout = timeout
		}
	}
}

// StatsSnapshot captures an atomic telemetry snapshot of the limiter.
type StatsSnapshot struct {
	CurrentLimit  float64
	InFlight      int
	MinRTT        time.Duration
	LastSampleRTT time.Duration
	Algorithm     string
	TotalAcquired uint64
	TotalRejected uint64
	TotalSuccess  uint64
	TotalErrors   uint64
	TotalIgnored  uint64
}

// Limiter manages dynamic concurrency limits based on live system latency feedback.
type Limiter struct {
	mu            sync.Mutex
	config        Config
	currentLimit  float64
	inFlight      int
	minRTTTracker *windowedMinRTT
	lastSampleRTT time.Duration
	waiters       []chan *tokenImpl
	isClosed      bool

	totalAcquired atomic.Uint64
	totalRejected atomic.Uint64
	totalSuccess  atomic.Uint64
	totalErrors   atomic.Uint64
	totalIgnored  atomic.Uint64
}

// New creates a new adaptive concurrency Limiter.
func New(opts ...Option) *Limiter {
	cfg := Config{
		InitialLimit:      10.0,
		MinLimit:          1.0,
		MaxLimit:          500.0,
		Algorithm:         NewVegasAlgorithm(),
		MinWindowDuration: 30 * time.Second,
		MinWindowSamples:  20,
		QueueCapacity:     0, // default fail fast
		QueueTimeout:      0,
	}

	for _, opt := range opts {
		opt(&cfg)
	}

	if cfg.InitialLimit < cfg.MinLimit {
		cfg.InitialLimit = cfg.MinLimit
	}
	if cfg.InitialLimit > cfg.MaxLimit {
		cfg.InitialLimit = cfg.MaxLimit
	}

	return &Limiter{
		config:        cfg,
		currentLimit:  cfg.InitialLimit,
		minRTTTracker: newWindowedMinRTT(cfg.MinWindowDuration, cfg.MinWindowSamples),
		waiters:       make([]chan *tokenImpl, 0),
	}
}

// TryAcquire attempts to acquire an execution permit immediately without blocking.
// Returns (Token, true) if capacity is available, or (nil, false) if saturated.
func (l *Limiter) TryAcquire() (Token, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.isClosed {
		return nil, false
	}

	maxAllowed := int(math.Ceil(l.currentLimit))
	if l.inFlight >= maxAllowed {
		l.totalRejected.Add(1)
		return nil, false
	}

	l.inFlight++
	l.totalAcquired.Add(1)

	tok := &tokenImpl{
		limiter:   l,
		startTime: time.Now(),
		inFlight:  l.inFlight,
		limit:     l.currentLimit,
	}
	return tok, true
}

// Acquire requests a concurrency permit, blocking in queue if capacity is reached
// and queueing is enabled, or failing immediately with ErrLimitExceeded.
func (l *Limiter) Acquire(ctx context.Context) (Token, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	if l.isClosed {
		l.mu.Unlock()
		return nil, ErrLimiterClosed
	}

	maxAllowed := int(math.Ceil(l.currentLimit))
	if l.inFlight < maxAllowed {
		l.inFlight++
		l.totalAcquired.Add(1)
		tok := &tokenImpl{
			limiter:   l,
			startTime: time.Now(),
			inFlight:  l.inFlight,
			limit:     l.currentLimit,
		}
		l.mu.Unlock()
		return tok, nil
	}

	if l.config.QueueCapacity <= 0 || len(l.waiters) >= l.config.QueueCapacity {
		l.totalRejected.Add(1)
		l.mu.Unlock()
		return nil, ErrLimitExceeded
	}

	waitCh := make(chan *tokenImpl, 1)
	l.waiters = append(l.waiters, waitCh)
	l.mu.Unlock()

	var timer *time.Timer
	var timeoutCh <-chan time.Time
	if l.config.QueueTimeout > 0 {
		timer = time.NewTimer(l.config.QueueTimeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}

	select {
	case <-ctx.Done():
		if !l.removeWaiter(waitCh) {
			tok := <-waitCh
			if tok != nil {
				tok.OnIgnore()
			}
		}
		return nil, ctx.Err()
	case <-timeoutCh:
		if !l.removeWaiter(waitCh) {
			tok := <-waitCh
			if tok != nil {
				tok.OnIgnore()
			}
		}
		l.totalRejected.Add(1)
		return nil, ErrLimitExceeded
	case tok := <-waitCh:
		if tok == nil {
			return nil, ErrLimiterClosed
		}
		return tok, nil
	}
}

func (l *Limiter) removeWaiter(ch chan *tokenImpl) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	for i, w := range l.waiters {
		if w == ch {
			l.waiters = append(l.waiters[:i], l.waiters[i+1:]...)
			return true
		}
	}
	return false
}

func (l *Limiter) release(rtt time.Duration, isError bool, hasDropped bool, isIgnored ...bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(isIgnored) > 0 && isIgnored[0] {
		l.totalIgnored.Add(1)
	} else if isError {
		l.totalErrors.Add(1)
		if hasDropped {
			sample := Sample{
				RTT:        rtt,
				InFlight:   l.inFlight,
				MinRTT:     l.minRTTTracker.Get(),
				HasDropped: true,
			}
			newLimit := l.config.Algorithm.Update(sample, l.currentLimit)
			l.currentLimit = clamp(newLimit, l.config.MinLimit, l.config.MaxLimit)
		}
	} else {
		l.totalSuccess.Add(1)
		minRTT := l.minRTTTracker.Observe(rtt)
		l.lastSampleRTT = rtt

		sample := Sample{
			RTT:        rtt,
			InFlight:   l.inFlight,
			MinRTT:     minRTT,
			HasDropped: false,
		}
		newLimit := l.config.Algorithm.Update(sample, l.currentLimit)
		l.currentLimit = clamp(newLimit, l.config.MinLimit, l.config.MaxLimit)
	}

	maxAllowed := int(math.Ceil(l.currentLimit))
	if len(l.waiters) > 0 && l.inFlight <= maxAllowed {
		nextWaiter := l.waiters[0]
		l.waiters = l.waiters[1:]
		l.totalAcquired.Add(1)
		tok := &tokenImpl{
			limiter:   l,
			startTime: time.Now(),
			inFlight:  l.inFlight,
			limit:     l.currentLimit,
		}
		nextWaiter <- tok
		return
	}

	l.inFlight--
	if l.inFlight < 0 {
		l.inFlight = 0
	}
}

// Close marks the limiter as closed and rejects further acquires.
func (l *Limiter) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.isClosed = true
	for _, w := range l.waiters {
		w <- nil
	}
	l.waiters = nil
}

// Snapshot returns a point-in-time telemetry snapshot of the limiter state.
func (l *Limiter) Snapshot() StatsSnapshot {
	l.mu.Lock()
	defer l.mu.Unlock()

	return StatsSnapshot{
		CurrentLimit:  l.currentLimit,
		InFlight:      l.inFlight,
		MinRTT:        l.minRTTTracker.Get(),
		LastSampleRTT: l.lastSampleRTT,
		Algorithm:     l.config.Algorithm.Name(),
		TotalAcquired: l.totalAcquired.Load(),
		TotalRejected: l.totalRejected.Load(),
		TotalSuccess:  l.totalSuccess.Load(),
		TotalErrors:   l.totalErrors.Load(),
		TotalIgnored:  l.totalIgnored.Load(),
	}
}

// Execute wraps an operation with adaptive concurrency control.
func Execute[T any](ctx context.Context, l *Limiter, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	token, err := l.Acquire(ctx)
	if err != nil {
		return zero, err
	}

	val, err := fn(ctx)
	if err != nil {
		token.OnError(err)
		return zero, err
	}

	token.OnSuccess()
	return val, nil
}
