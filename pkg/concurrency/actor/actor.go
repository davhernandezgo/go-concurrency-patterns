package actor

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// State represents the current lifecycle state of an actor.
type State uint32

const (
	// StateStarting indicates the actor has been spawned and is initializing.
	StateStarting State = iota
	// StateRunning indicates the actor is actively consuming its mailbox.
	StateRunning
	// StateRestarting indicates the actor is undergoing supervised state re-initialization.
	StateRestarting
	// StateStopping indicates the actor is draining remaining queued messages or shutting down.
	StateStopping
	// StateStopped indicates the actor goroutine and all child actors have terminated.
	StateStopped
)

// String returns the human-readable string representation of an actor State.
func (s State) String() string {
	switch s {
	case StateStarting:
		return "STARTING"
	case StateRunning:
		return "RUNNING"
	case StateRestarting:
		return "RESTARTING"
	case StateStopping:
		return "STOPPING"
	case StateStopped:
		return "STOPPED"
	default:
		return "UNKNOWN"
	}
}

// Handler processes a single message inside an actor's isolated goroutine.
// Returning a non-nil error triggers the configured SupervisorStrategy.
type Handler[M any] func(ctx *Context[M], msg M) error

// BehaviorFactory creates a fresh Handler instance on initial start and after each supervised restart.
type BehaviorFactory[M any] func() Handler[M]

// StaticBehavior wraps a stateless or externally-managed Handler as a BehaviorFactory.
func StaticBehavior[M any](h Handler[M]) BehaviorFactory[M] {
	return func() Handler[M] {
		return h
	}
}

// LifecycleHooks provides optional lifecycle callbacks executed inside the actor's goroutine.
type LifecycleHooks[M any] struct {
	PreStart   func(ctx *Context[M]) error
	PostStop   func(ctx *Context[M])
	PreRestart func(ctx *Context[M], reason error)
}

// Stats captures a point-in-time telemetry snapshot of an actor.
type Stats struct {
	Processed  uint64
	Failures   uint64
	Panics     uint64
	Restarts   uint64
	Dropped    uint64
	MailboxLen int
	State      State
}

// SystemStats captures system-wide telemetry for an actor System.
type SystemStats struct {
	ActiveActors     int
	TotalSpawned     uint64
	TotalDeadLetters uint64
}

type actorNode interface {
	Name() string
	Stop()
	StopAsync()
	StopNow()
	stopNowAsync()
	Done() <-chan struct{}
	notifyFailure(reason error)
}

// SystemOption configures an actor System.
type SystemOption func(*systemConfig)

type systemConfig struct {
	ctx                context.Context
	defaultMailboxSize int
	deadLetterHandler  DeadLetterHandler
}

// WithSystemContext sets the root context inherited by actors spawned in the system.
func WithSystemContext(ctx context.Context) SystemOption {
	return func(c *systemConfig) {
		if ctx != nil {
			c.ctx = ctx
		}
	}
}

// WithDefaultMailboxSize sets the default bounded mailbox capacity for spawned actors.
func WithDefaultMailboxSize(size int) SystemOption {
	return func(c *systemConfig) {
		c.defaultMailboxSize = size
	}
}

// WithDeadLetterHandler sets a callback invoked whenever a message cannot be delivered or is dropped.
func WithDeadLetterHandler(h DeadLetterHandler) SystemOption {
	return func(c *systemConfig) {
		c.deadLetterHandler = h
	}
}

// System manages the registry, lifecycle, and graceful shutdown of an actor hierarchy.
type System struct {
	ctx                context.Context
	cancel             context.CancelFunc
	defaultMailboxSize int
	deadLetterHandler  DeadLetterHandler

	mu          sync.RWMutex
	actors      map[string]actorNode
	roots       map[string]actorNode
	stopped     atomic.Bool
	spawned     atomic.Uint64
	deadLetters atomic.Uint64
}

// NewSystem constructs a new actor System with the given options.
func NewSystem(opts ...SystemOption) *System {
	cfg := &systemConfig{
		ctx:                context.Background(),
		defaultMailboxSize: 256,
	}
	for _, opt := range opts {
		opt(cfg)
	}
	if cfg.defaultMailboxSize <= 0 {
		cfg.defaultMailboxSize = 256
	}

	ctx, cancel := context.WithCancel(cfg.ctx)
	return &System{
		ctx:                ctx,
		cancel:             cancel,
		defaultMailboxSize: cfg.defaultMailboxSize,
		deadLetterHandler:  cfg.deadLetterHandler,
		actors:             make(map[string]actorNode),
		roots:              make(map[string]actorNode),
	}
}

func (s *System) recordDeadLetter(dl DeadLetter) {
	s.deadLetters.Add(1)
	if s.deadLetterHandler != nil {
		s.deadLetterHandler(dl)
	}
}

func (s *System) register(fullName string, node actorNode, isRoot bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped.Load() {
		return ErrSystemStopped
	}
	if _, exists := s.actors[fullName]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateActor, fullName)
	}
	s.actors[fullName] = node
	if isRoot {
		s.roots[fullName] = node
	}
	s.spawned.Add(1)
	return nil
}

func (s *System) unregister(fullName string) {
	s.mu.Lock()
	delete(s.actors, fullName)
	delete(s.roots, fullName)
	s.mu.Unlock()
}

// Lookup returns a registered actor node by its full hierarchical name, if active.
func (s *System) Lookup(name string) bool {
	s.mu.RLock()
	_, ok := s.actors[name]
	s.mu.RUnlock()
	return ok
}

// ActiveNames returns a snapshot of all currently registered actor names.
func (s *System) ActiveNames() []string {
	s.mu.RLock()
	names := make([]string, 0, len(s.actors))
	for name := range s.actors {
		names = append(names, name)
	}
	s.mu.RUnlock()
	return names
}

// Stats returns system-wide actor and dead-letter telemetry.
func (s *System) Stats() SystemStats {
	s.mu.RLock()
	active := len(s.actors)
	s.mu.RUnlock()

	return SystemStats{
		ActiveActors:     active,
		TotalSpawned:     s.spawned.Load(),
		TotalDeadLetters: s.deadLetters.Load(),
	}
}

// Shutdown gracefully stops all root actors (and their descendants) and waits until
// they finish draining or ctx expires. If ctx expires first, remaining actors are force-stopped.
func (s *System) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.stopped.Store(true)

	s.mu.RLock()
	roots := make([]actorNode, 0, len(s.roots))
	for _, r := range s.roots {
		roots = append(roots, r)
	}
	s.mu.RUnlock()

	for _, r := range roots {
		r.StopAsync()
	}

	allDone := make(chan struct{})
	go func() {
		for _, r := range roots {
			<-r.Done()
		}
		close(allDone)
	}()

	select {
	case <-allDone:
		s.cancel()
		return nil
	case <-ctx.Done():
		s.cancel()
		for _, r := range roots {
			r.stopNowAsync()
		}
		<-allDone
		return ctx.Err()
	}
}

// Option configures an individual actor spawned via Spawn or SpawnChild.
type Option[M any] func(*actorConfig[M])

type actorConfig[M any] struct {
	mailboxSize      int
	overflowStrategy OverflowStrategy
	supervisor       SupervisorStrategy
	hooks            LifecycleHooks[M]
	deadLetter       DeadLetterHandler
}

// WithMailboxSize configures the bounded mailbox capacity for an actor.
func WithMailboxSize[M any](size int) Option[M] {
	return func(c *actorConfig[M]) {
		c.mailboxSize = size
	}
}

// WithOverflowStrategy configures mailbox behavior when the mailbox reaches capacity.
func WithOverflowStrategy[M any](strategy OverflowStrategy) Option[M] {
	return func(c *actorConfig[M]) {
		c.overflowStrategy = strategy
	}
}

// WithSupervisor configures the supervision strategy applied when the actor errors or panics.
func WithSupervisor[M any](strategy SupervisorStrategy) Option[M] {
	return func(c *actorConfig[M]) {
		if strategy.Decider == nil {
			strategy.Decider = AlwaysRestart
		}
		c.supervisor = strategy
	}
}

// WithLifecycleHooks registers PreStart, PostStop, and PreRestart callbacks.
func WithLifecycleHooks[M any](hooks LifecycleHooks[M]) Option[M] {
	return func(c *actorConfig[M]) {
		c.hooks = hooks
	}
}

// WithDeadLetterCallback registers an actor-specific dead-letter observer in addition to the system handler.
func WithDeadLetterCallback[M any](h DeadLetterHandler) Option[M] {
	return func(c *actorConfig[M]) {
		c.deadLetter = h
	}
}

// Context is passed to an actor's Handler and lifecycle hooks, providing access to
// its self reference, lifecycle context, system registry, and self-termination.
type Context[M any] struct {
	ref *Ref[M]
}

// Self returns the typed reference to the currently executing actor.
func (c *Context[M]) Self() *Ref[M] {
	return c.ref
}

// Name returns the actor's full hierarchical name.
func (c *Context[M]) Name() string {
	return c.ref.name
}

// Context returns a context that is cancelled when the actor is force-stopped via StopNow
// or when the parent System cancels its root context. It remains active during graceful Stop drain.
func (c *Context[M]) Context() context.Context {
	return c.ref.ctx
}

// System returns the owning actor System.
func (c *Context[M]) System() *System {
	return c.ref.system
}

// Stop initiates an asynchronous graceful shutdown of the actor from inside its handler.
// Remaining queued messages are drained before the actor terminates.
func (c *Context[M]) Stop() {
	c.ref.StopAsync()
}

// Ref is a thread-safe, typed handle for interacting with a running actor.
type Ref[M any] struct {
	name       string
	system     *System
	parent     actorNode
	mailbox    *mailbox[M]
	factory    BehaviorFactory[M]
	handler    Handler[M]
	supervisor SupervisorStrategy
	hooks      LifecycleHooks[M]
	restarts   restartTracker
	actorCtx   *Context[M]

	ctx    context.Context
	cancel context.CancelFunc

	state     atomic.Uint32
	processed atomic.Uint64
	failures  atomic.Uint64
	panics    atomic.Uint64
	restarted atomic.Uint64

	stopCh     chan struct{}
	escalateCh chan error
	doneCh     chan struct{}

	drainOnce sync.Once
	stopOnce  sync.Once

	childrenMu sync.Mutex
	children   map[string]actorNode
	closing    bool

	removeFromParent func(childName string)
}

// Spawn creates and starts a new root actor registered under name in sys.
func Spawn[M any](sys *System, name string, factory BehaviorFactory[M], opts ...Option[M]) (*Ref[M], error) {
	if sys == nil || name == "" || factory == nil {
		return nil, ErrInvalidConfig
	}
	return spawnActor(sys, nil, nil, name, name, factory, opts...)
}

// SpawnChild creates and starts a supervised child actor under parent.
// Child names are scoped hierarchically as "<parentName>/<childName>".
func SpawnChild[P any, C any](parent *Context[P], name string, factory BehaviorFactory[C], opts ...Option[C]) (*Ref[C], error) {
	if parent == nil || parent.ref == nil || name == "" || factory == nil {
		return nil, ErrInvalidConfig
	}
	pRef := parent.ref
	fullName := pRef.name + "/" + name
	return spawnActor(pRef.system, pRef, pRef.removeChild, fullName, name, factory, opts...)
}

func spawnActor[M any](
	sys *System,
	parent actorNode,
	removeFromParent func(string),
	fullName string,
	shortName string,
	factory BehaviorFactory[M],
	opts ...Option[M],
) (*Ref[M], error) {
	if sys.stopped.Load() {
		return nil, ErrSystemStopped
	}

	cfg := &actorConfig[M]{
		mailboxSize:      sys.defaultMailboxSize,
		overflowStrategy: OverflowBlock,
		supervisor:       DefaultSupervisorStrategy(),
	}
	for _, opt := range opts {
		opt(cfg)
	}
	if cfg.mailboxSize <= 0 {
		return nil, ErrInvalidConfig
	}

	dlHandler := func(dl DeadLetter) {
		sys.recordDeadLetter(dl)
		if cfg.deadLetter != nil {
			cfg.deadLetter(dl)
		}
	}

	ctx, cancel := context.WithCancel(sys.ctx)
	ref := &Ref[M]{
		name:             fullName,
		system:           sys,
		parent:           parent,
		mailbox:          newMailbox[M](fullName, cfg.mailboxSize, cfg.overflowStrategy, dlHandler),
		factory:          factory,
		supervisor:       cfg.supervisor,
		hooks:            cfg.hooks,
		ctx:              ctx,
		cancel:           cancel,
		stopCh:           make(chan struct{}),
		escalateCh:       make(chan error, 16),
		doneCh:           make(chan struct{}),
		children:         make(map[string]actorNode),
		removeFromParent: removeFromParent,
	}
	ref.state.Store(uint32(StateStarting))
	ref.actorCtx = &Context[M]{ref: ref}

	// If spawning a child, register with parent first while checking parent isn't stopping.
	if pRef, ok := parent.(interface {
		addChild(shortName string, child actorNode) error
	}); ok && parent != nil {
		if err := pRef.addChild(shortName, ref); err != nil {
			cancel()
			return nil, err
		}
	}

	if err := sys.register(fullName, ref, parent == nil); err != nil {
		if removeFromParent != nil {
			removeFromParent(shortName)
		}
		cancel()
		return nil, err
	}

	go ref.run(shortName)
	return ref, nil
}

func (r *Ref[M]) addChild(shortName string, child actorNode) error {
	r.childrenMu.Lock()
	defer r.childrenMu.Unlock()

	if r.closing {
		return ErrActorStopped
	}
	if _, exists := r.children[shortName]; exists {
		return fmt.Errorf("%w: %s/%s", ErrDuplicateActor, r.name, shortName)
	}
	r.children[shortName] = child
	return nil
}

func (r *Ref[M]) removeChild(shortName string) {
	r.childrenMu.Lock()
	delete(r.children, shortName)
	r.childrenMu.Unlock()
}

// Name returns the actor's full hierarchical name.
func (r *Ref[M]) Name() string {
	return r.name
}

// State returns the actor's current lifecycle State.
func (r *Ref[M]) State() State {
	return State(r.state.Load())
}

// Done returns a channel that closes once the actor and all its children have stopped.
func (r *Ref[M]) Done() <-chan struct{} {
	return r.doneCh
}

// Stats returns a point-in-time telemetry snapshot of the actor.
func (r *Ref[M]) Stats() Stats {
	return Stats{
		Processed:  r.processed.Load(),
		Failures:   r.failures.Load(),
		Panics:     r.panics.Load(),
		Restarts:   r.restarted.Load(),
		Dropped:    r.mailbox.droppedCount(),
		MailboxLen: r.mailbox.len(),
		State:      r.State(),
	}
}

// Tell sends a message asynchronously to the actor's mailbox according to its OverflowStrategy.
func (r *Ref[M]) Tell(ctx context.Context, msg M) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return r.mailbox.send(ctx, envelope[M]{msg: msg})
}

// TryTell attempts to enqueue a message without blocking.
// Returns (true, nil) if enqueued, or (false, err) if full or stopped.
func (r *Ref[M]) TryTell(msg M) (bool, error) {
	return r.mailbox.trySend(envelope[M]{msg: msg})
}

// Ask sends a request message constructed via buildMsg and waits for a typed reply R,
// respecting ctx cancellation and immediately failing if the actor stops or crashes before replying.
func Ask[M any, R any](ctx context.Context, ref *Ref[M], buildMsg func(reply func(R, error)) M) (R, error) {
	var zero R
	if ref == nil || buildMsg == nil {
		return zero, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}

	type askResult struct {
		val R
		err error
	}

	replyCh := make(chan askResult, 1)
	var replyOnce sync.Once
	reply := func(val R, err error) {
		replyOnce.Do(func() {
			replyCh <- askResult{val: val, err: err}
		})
	}

	env := envelope[M]{
		msg: buildMsg(reply),
		onFail: func(err error) {
			reply(zero, err)
		},
	}

	if err := ref.mailbox.send(ctx, env); err != nil {
		return zero, err
	}

	select {
	case res := <-replyCh:
		return res.val, res.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

// StopAsync initiates a graceful shutdown without waiting for termination.
// Queued messages already in the mailbox are processed before exiting.
func (r *Ref[M]) StopAsync() {
	r.drainOnce.Do(func() {
		for {
			cur := r.state.Load()
			if cur == uint32(StateStopped) || cur == uint32(StateStopping) {
				break
			}
			if r.state.CompareAndSwap(cur, uint32(StateStopping)) {
				break
			}
		}
		r.mailbox.markDraining()
		go r.mailbox.closeForDrain()
	})
}

// Stop initiates a graceful shutdown and blocks until the actor and all children finish draining.
func (r *Ref[M]) Stop() {
	r.StopAsync()
	<-r.doneCh
}

func (r *Ref[M]) stopNowAsync() {
	r.stopOnce.Do(func() {
		for {
			cur := r.state.Load()
			if cur == uint32(StateStopped) {
				break
			}
			if r.state.CompareAndSwap(cur, uint32(StateStopping)) {
				break
			}
		}
		r.mailbox.markDraining()
		r.cancel()
		close(r.stopCh)
	})
}

// StopNow immediately aborts the actor without draining queued messages and waits for termination.
// Queued Ask callers fail immediately with ErrActorStopped.
func (r *Ref[M]) StopNow() {
	r.stopNowAsync()
	<-r.doneCh
}

func (r *Ref[M]) notifyFailure(reason error) {
	select {
	case r.escalateCh <- reason:
	default:
	}
}

func (r *Ref[M]) run(shortName string) {
	defer func() {
		r.stopChildren(r.isForceStopped())
		r.runPostStop()
		r.state.Store(uint32(StateStopped))
		r.system.unregister(r.name)
		if r.removeFromParent != nil {
			r.removeFromParent(shortName)
		}
		close(r.doneCh)
	}()

	if !r.initHandler() {
		r.abortRemaining(ErrActorStopped)
		return
	}

	if err := r.runPreStart(); err != nil {
		if !r.handleFailure(err) {
			r.abortRemaining(err)
			return
		}
	}

	r.state.Store(uint32(StateRunning))

	for {
		// Priority check for immediate abort or child escalation
		select {
		case <-r.stopCh:
			r.abortRemaining(ErrActorStopped)
			return
		case escErr := <-r.escalateCh:
			if !r.handleFailure(escErr) {
				r.abortRemaining(escErr)
				return
			}
			continue
		default:
		}

		select {
		case <-r.stopCh:
			r.abortRemaining(ErrActorStopped)
			return
		case escErr := <-r.escalateCh:
			if !r.handleFailure(escErr) {
				r.abortRemaining(escErr)
				return
			}
		case env, ok := <-r.mailbox.ch:
			if !ok {
				return
			}
			if err := r.processEnvelope(env); err != nil {
				if !r.handleFailure(err) {
					r.abortRemaining(ErrActorStopped)
					return
				}
			}
		}
	}
}

func (r *Ref[M]) isForceStopped() bool {
	select {
	case <-r.stopCh:
		return true
	default:
		return false
	}
}

func (r *Ref[M]) initHandler() (ok bool) {
	defer func() {
		if rec := recover(); rec != nil {
			r.panics.Add(1)
			r.failures.Add(1)
			ok = false
		}
	}()
	r.handler = r.factory()
	return r.handler != nil
}

func (r *Ref[M]) runPreStart() (err error) {
	if r.hooks.PreStart == nil {
		return nil
	}
	defer func() {
		if rec := recover(); rec != nil {
			r.panics.Add(1)
			r.failures.Add(1)
			err = &PanicError{Value: rec, Stack: debug.Stack()}
		}
	}()
	if hookErr := r.hooks.PreStart(r.actorCtx); hookErr != nil {
		r.failures.Add(1)
		return hookErr
	}
	return nil
}

func (r *Ref[M]) runPostStop() {
	if r.hooks.PostStop == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	r.hooks.PostStop(r.actorCtx)
}

func (r *Ref[M]) runPreRestart(reason error) {
	if r.hooks.PreRestart == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	r.hooks.PreRestart(r.actorCtx, reason)
}

func (r *Ref[M]) processEnvelope(env envelope[M]) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			r.panics.Add(1)
			r.failures.Add(1)
			pErr := &PanicError{Value: rec, Stack: debug.Stack()}
			env.fail(pErr)
			err = pErr
		}
	}()

	if callErr := r.handler(r.actorCtx, env.msg); callErr != nil {
		r.failures.Add(1)
		env.fail(callErr)
		return callErr
	}
	r.processed.Add(1)
	return nil
}

func (r *Ref[M]) handleFailure(reason error) bool {
	decider := r.supervisor.Decider
	if decider == nil {
		decider = AlwaysRestart
	}

	switch decider(reason) {
	case DirectiveResume:
		return true

	case DirectiveStop:
		return false

	case DirectiveEscalate:
		if r.parent != nil {
			r.parent.notifyFailure(reason)
		}
		return false

	case DirectiveRestart:
		allowed, attempt := r.restarts.allowRestart(time.Now(), r.supervisor.MaxRestarts, r.supervisor.Window)
		if !allowed {
			if r.supervisor.EscalateOnExhaustion && r.parent != nil {
				r.parent.notifyFailure(reason)
			}
			return false
		}

		r.state.Store(uint32(StateRestarting))
		r.runPreRestart(reason)
		r.stopChildren(false)
		r.childrenMu.Lock()
		r.closing = false
		r.childrenMu.Unlock()

		if delay := r.supervisor.backoffDelay(attempt); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-r.stopCh:
				timer.Stop()
				return false
			}
		}

		if !r.initHandler() {
			return false
		}
		r.restarted.Add(1)

		if err := r.runPreStart(); err != nil {
			return false
		}

		if r.isForceStopped() {
			return false
		}
		r.state.Store(uint32(StateRunning))
		return true

	default:
		return false
	}
}

func (r *Ref[M]) abortRemaining(err error) {
	r.mailbox.closeForDrain()
	for env := range r.mailbox.ch {
		env.fail(err)
		r.mailbox.emitDeadLetter(env.msg, err)
	}
}

func (r *Ref[M]) stopChildren(immediate bool) {
	r.childrenMu.Lock()
	r.closing = true
	snapshot := make([]actorNode, 0, len(r.children))
	for _, child := range r.children {
		snapshot = append(snapshot, child)
	}
	r.childrenMu.Unlock()

	for _, child := range snapshot {
		if immediate {
			child.stopNowAsync()
		} else {
			child.StopAsync()
		}
	}

	for _, child := range snapshot {
		<-child.Done()
	}
}
