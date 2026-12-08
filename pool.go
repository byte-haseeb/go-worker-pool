// Package workerpool runs tasks on a fixed number of goroutines with a
// bounded queue, retries with backoff, and a shutdown that drains queued work.
//
// The bounded queue is the point: when producers are faster than workers,
// Submit blocks (or TrySubmit says no) instead of piling up unbounded memory.
package workerpool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Task is one unit of work. It should return promptly when ctx is cancelled.
type Task func(ctx context.Context) error

var (
	// ErrClosed is returned when submitting to a pool that is shutting down.
	ErrClosed = errors.New("workerpool: pool is closed")
	// ErrQueueFull is returned by TrySubmit when no queue slot is free.
	ErrQueueFull = errors.New("workerpool: queue is full")
)

// Options configures a Pool. Zero values give sensible defaults.
type Options struct {
	// Workers is the number of goroutines running tasks. Default 4.
	Workers int
	// QueueSize is how many tasks can wait for a free worker. Default Workers*2.
	QueueSize int
	// MaxRetries is the number of extra attempts after a failure. Default 0.
	MaxRetries int
	// Backoff returns the wait before retry n (n starts at 1).
	// Default: exponential from 50ms, capped at 2s.
	Backoff func(attempt int) time.Duration
	// TaskTimeout limits how long one attempt of a task may run. When it
	// passes, the context given to the task is cancelled with
	// context.DeadlineExceeded. Each retry gets a fresh deadline.
	// Default 0, which means no limit.
	//
	// The pool cannot stop a goroutine from outside, so a task that ignores
	// its context still holds its worker until it returns.
	TaskTimeout time.Duration
	// OnError is called once for each task that still fails after its retries.
	OnError func(err error)
}

// Stats is a snapshot of the pool's counters.
type Stats struct {
	Submitted int64
	Succeeded int64
	Failed    int64
	Retries   int64
	// Timeouts counts attempts that failed after TaskTimeout passed.
	Timeouts int64
}

// Pool runs submitted tasks on a fixed set of workers.
type Pool struct {
	opts   Options
	tasks  chan Task
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.RWMutex
	closed bool

	// pending counts tasks that are queued or running. idle is closed
	// whenever pending is zero, so Wait can block on it.
	pendMu  sync.Mutex
	pending int
	idle    chan struct{}

	submitted atomic.Int64
	succeeded atomic.Int64
	failed    atomic.Int64
	retries   atomic.Int64
	timeouts  atomic.Int64
}

// New starts a pool. Call Shutdown when done to release its goroutines.
func New(opts Options) *Pool {
	if opts.Workers <= 0 {
		opts.Workers = 4
	}
	if opts.QueueSize <= 0 {
		opts.QueueSize = opts.Workers * 2
	}
	if opts.MaxRetries < 0 {
		opts.MaxRetries = 0
	}
	if opts.TaskTimeout < 0 {
		opts.TaskTimeout = 0
	}
	if opts.Backoff == nil {
		opts.Backoff = ExponentialBackoff(50*time.Millisecond, 2*time.Second)
	}

	ctx, cancel := context.WithCancel(context.Background())
	idle := make(chan struct{})
	close(idle) // nothing pending yet
	p := &Pool{
		opts:   opts,
		tasks:  make(chan Task, opts.QueueSize),
		ctx:    ctx,
		cancel: cancel,
		idle:   idle,
	}
	p.wg.Add(opts.Workers)
	for i := 0; i < opts.Workers; i++ {
		go p.worker()
	}
	return p
}

// Submit queues a task, waiting for a free slot if the queue is full.
// It returns ctx.Err() if ctx ends first, or ErrClosed after Shutdown.
func (p *Pool) Submit(ctx context.Context, t Task) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	// Count the task before it can reach a worker, so a fast worker never
	// marks it done before it was counted.
	p.addPending()
	select {
	case p.tasks <- t:
		p.submitted.Add(1)
		return nil
	case <-ctx.Done():
		p.donePending()
		return ctx.Err()
	case <-p.ctx.Done():
		p.donePending()
		return ErrClosed
	}
}

// TrySubmit queues a task only if a slot is free right now.
// It returns ErrQueueFull otherwise, so callers can shed load.
func (p *Pool) TrySubmit(t Task) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	p.addPending()
	select {
	case p.tasks <- t:
		p.submitted.Add(1)
		return nil
	default:
		p.donePending()
		return ErrQueueFull
	}
}

// Wait blocks until no task is queued or running, without closing the pool,
// so you can submit a batch, wait for it, then submit the next one. Tasks
// that submit more tasks are covered: the new task is counted before the
// one that submitted it finishes. It returns ctx.Err() if ctx ends first.
//
// If other goroutines keep submitting while you wait, Wait may never see the
// pool empty. Use it when you control the producers.
func (p *Pool) Wait(ctx context.Context) error {
	p.pendMu.Lock()
	idle := p.idle
	p.pendMu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Pending returns how many tasks are queued or running right now.
func (p *Pool) Pending() int {
	p.pendMu.Lock()
	defer p.pendMu.Unlock()
	return p.pending
}

func (p *Pool) addPending() {
	p.pendMu.Lock()
	if p.pending == 0 {
		p.idle = make(chan struct{})
	}
	p.pending++
	p.pendMu.Unlock()
}

func (p *Pool) donePending() {
	p.pendMu.Lock()
	p.pending--
	if p.pending == 0 {
		close(p.idle)
	}
	p.pendMu.Unlock()
}

// Shutdown stops accepting tasks and waits until queued and running tasks
// finish. If ctx ends first, the context passed to running tasks is cancelled,
// tasks still in the queue are dropped as failed, and ctx.Err() is returned
// once the workers have stopped. Calling Shutdown more than once is safe.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.tasks)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.cancel()
		return nil
	case <-ctx.Done():
		p.cancel()
		<-done
		return ctx.Err()
	}
}

// Stats returns the current counters.
func (p *Pool) Stats() Stats {
	return Stats{
		Submitted: p.submitted.Load(),
		Succeeded: p.succeeded.Load(),
		Failed:    p.failed.Load(),
		Retries:   p.retries.Load(),
		Timeouts:  p.timeouts.Load(),
	}
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for t := range p.tasks {
		if err := p.ctx.Err(); err != nil {
			// Shutdown timed out: drop what is left in the queue.
			p.fail(err)
		} else {
			p.run(t)
		}
		p.donePending()
	}
}

func (p *Pool) run(t Task) {
	for attempt := 0; ; attempt++ {
		err := p.call(t)
		if err == nil {
			p.succeeded.Add(1)
			return
		}
		if attempt >= p.opts.MaxRetries || isPermanent(err) || p.ctx.Err() != nil {
			p.fail(err)
			return
		}

		p.retries.Add(1)
		timer := time.NewTimer(p.opts.Backoff(attempt + 1))
		select {
		case <-timer.C:
		case <-p.ctx.Done():
			timer.Stop()
			p.fail(err)
			return
		}
	}
}

// call runs one attempt of the task and turns a panic into a permanent error,
// so one bad task cannot take a worker down with it. With TaskTimeout set, the
// attempt gets its own deadline on top of the pool's context.
func (p *Pool) call(t Task) (err error) {
	ctx := p.ctx
	if p.opts.TaskTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(p.ctx, p.opts.TaskTimeout)
		defer cancel()
	}
	defer func() {
		if r := recover(); r != nil {
			err = Permanent(fmt.Errorf("workerpool: task panicked: %v", r))
		}
	}()

	err = t(ctx)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		p.timeouts.Add(1)
	}
	return err
}

func (p *Pool) fail(err error) {
	p.failed.Add(1)
	if p.opts.OnError != nil {
		p.opts.OnError(err)
	}
}

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks an error as not worth retrying, for example bad input.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

func isPermanent(err error) bool {
	var pe permanentError
	return errors.As(err, &pe)
}

// ExponentialBackoff doubles the wait on each retry, starting at base and
// never going above maxDelay.
func ExponentialBackoff(base, maxDelay time.Duration) func(attempt int) time.Duration {
	return func(attempt int) time.Duration {
		if attempt < 1 {
			attempt = 1
		}
		if attempt > 30 {
			return maxDelay
		}
		d := base << (attempt - 1)
		if d <= 0 || d > maxDelay {
			return maxDelay
		}
		return d
	}
}
