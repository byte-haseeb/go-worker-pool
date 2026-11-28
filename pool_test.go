package workerpool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func noWait(int) time.Duration { return 0 }

func noop(context.Context) error { return nil }

func TestRunsAllTasks(t *testing.T) {
	p := New(Options{Workers: 4})
	var done atomic.Int64
	for i := 0; i < 100; i++ {
		err := p.Submit(context.Background(), func(context.Context) error {
			done.Add(1)
			return nil
		})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
	}
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if got := done.Load(); got != 100 {
		t.Fatalf("ran %d tasks, want 100", got)
	}
	if s := p.Stats(); s.Submitted != 100 || s.Succeeded != 100 || s.Failed != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestConcurrencyIsBounded(t *testing.T) {
	const workers = 3
	p := New(Options{Workers: workers})
	var running, peak atomic.Int64
	for i := 0; i < 30; i++ {
		_ = p.Submit(context.Background(), func(context.Context) error {
			n := running.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			running.Add(-1)
			return nil
		})
	}
	_ = p.Shutdown(context.Background())
	if got := peak.Load(); got > workers {
		t.Fatalf("peak concurrency %d, want at most %d", got, workers)
	}
}

func TestRetriesThenSucceeds(t *testing.T) {
	p := New(Options{Workers: 1, MaxRetries: 3, Backoff: noWait})
	var calls atomic.Int64
	_ = p.Submit(context.Background(), func(context.Context) error {
		if calls.Add(1) < 3 {
			return errors.New("temporary")
		}
		return nil
	})
	_ = p.Shutdown(context.Background())

	if got := calls.Load(); got != 3 {
		t.Fatalf("task called %d times, want 3", got)
	}
	if s := p.Stats(); s.Retries != 2 || s.Succeeded != 1 || s.Failed != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestGivesUpAfterMaxRetries(t *testing.T) {
	var reported atomic.Int64
	p := New(Options{
		Workers:    1,
		MaxRetries: 2,
		Backoff:    noWait,
		OnError:    func(error) { reported.Add(1) },
	})
	var calls atomic.Int64
	_ = p.Submit(context.Background(), func(context.Context) error {
		calls.Add(1)
		return errors.New("downstream is down")
	})
	_ = p.Shutdown(context.Background())

	if got := calls.Load(); got != 3 {
		t.Fatalf("task called %d times, want 3 (1 try + 2 retries)", got)
	}
	if got := reported.Load(); got != 1 {
		t.Fatalf("OnError called %d times, want 1", got)
	}
	if s := p.Stats(); s.Failed != 1 || s.Retries != 2 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestPermanentErrorIsNotRetried(t *testing.T) {
	badInput := errors.New("bad input")
	var got error
	p := New(Options{
		Workers:    1,
		MaxRetries: 5,
		Backoff:    noWait,
		OnError:    func(err error) { got = err },
	})
	var calls atomic.Int64
	_ = p.Submit(context.Background(), func(context.Context) error {
		calls.Add(1)
		return Permanent(badInput)
	})
	_ = p.Shutdown(context.Background())

	if n := calls.Load(); n != 1 {
		t.Fatalf("task called %d times, want 1", n)
	}
	if !errors.Is(got, badInput) {
		t.Fatalf("OnError got %v, want it to wrap %v", got, badInput)
	}
}

func TestPanicIsRecoveredAndPoolKeepsWorking(t *testing.T) {
	var reported atomic.Int64
	p := New(Options{Workers: 1, MaxRetries: 3, Backoff: noWait, OnError: func(error) { reported.Add(1) }})
	var panics, after atomic.Int64
	_ = p.Submit(context.Background(), func(context.Context) error {
		panics.Add(1)
		panic("boom")
	})
	_ = p.Submit(context.Background(), func(context.Context) error {
		after.Add(1)
		return nil
	})
	_ = p.Shutdown(context.Background())

	if n := panics.Load(); n != 1 {
		t.Fatalf("panicking task ran %d times, want 1 (panics are not retried)", n)
	}
	if n := after.Load(); n != 1 {
		t.Fatal("the worker did not survive the panic")
	}
	if n := reported.Load(); n != 1 {
		t.Fatalf("OnError called %d times, want 1", n)
	}
}

func TestSubmitAfterShutdown(t *testing.T) {
	p := New(Options{})
	_ = p.Shutdown(context.Background())
	if err := p.Submit(context.Background(), noop); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit after Shutdown: got %v, want ErrClosed", err)
	}
	if err := p.TrySubmit(noop); !errors.Is(err, ErrClosed) {
		t.Fatalf("TrySubmit after Shutdown: got %v, want ErrClosed", err)
	}
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

// blockWorker occupies the only worker until release is closed.
func blockWorker(t *testing.T, p *Pool) (release chan struct{}) {
	t.Helper()
	started := make(chan struct{})
	release = make(chan struct{})
	if err := p.TrySubmit(func(context.Context) error {
		close(started)
		<-release
		return nil
	}); err != nil {
		t.Fatalf("submit blocker: %v", err)
	}
	<-started
	return release
}

func TestTrySubmitReportsFullQueue(t *testing.T) {
	p := New(Options{Workers: 1, QueueSize: 1})
	release := blockWorker(t, p)

	if err := p.TrySubmit(noop); err != nil {
		t.Fatalf("this task should fill the queue: %v", err)
	}
	if err := p.TrySubmit(noop); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("got %v, want ErrQueueFull", err)
	}

	close(release)
	_ = p.Shutdown(context.Background())
}

func TestSubmitHonoursContext(t *testing.T) {
	p := New(Options{Workers: 1, QueueSize: 1})
	release := blockWorker(t, p)
	if err := p.TrySubmit(noop); err != nil {
		t.Fatalf("fill queue: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := p.Submit(ctx, noop); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}

	close(release)
	_ = p.Shutdown(context.Background())
}

func TestShutdownTimeoutCancelsRunningTasks(t *testing.T) {
	p := New(Options{Workers: 1})
	started := make(chan struct{})
	var sawCancel atomic.Bool
	_ = p.Submit(context.Background(), func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		sawCancel.Store(true)
		return ctx.Err()
	})
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := p.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
	if !sawCancel.Load() {
		t.Fatal("running task was not cancelled")
	}
}

func TestExponentialBackoff(t *testing.T) {
	ms := time.Millisecond
	b := ExponentialBackoff(10*ms, 50*ms)
	want := []time.Duration{10 * ms, 20 * ms, 40 * ms, 50 * ms, 50 * ms}
	for i, w := range want {
		if got := b(i + 1); got != w {
			t.Fatalf("attempt %d: got %v, want %v", i+1, got, w)
		}
	}
	if got := b(100); got != 50*ms {
		t.Fatalf("attempt 100: got %v, want the cap", got)
	}
}

func BenchmarkSubmit(b *testing.B) {
	p := New(Options{Workers: 8, QueueSize: 1024})
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = p.Submit(ctx, noop)
	}
	_ = p.Shutdown(ctx)
}
