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

func TestTaskTimeoutCancelsSlowTask(t *testing.T) {
	var got error
	p := New(Options{
		Workers:     1,
		TaskTimeout: 20 * time.Millisecond,
		OnError:     func(err error) { got = err },
	})
	var after atomic.Int64
	_ = p.Submit(context.Background(), func(ctx context.Context) error {
		<-ctx.Done() // a call that hangs until its context ends
		return ctx.Err()
	})
	_ = p.Submit(context.Background(), func(context.Context) error {
		after.Add(1)
		return nil
	})
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	if !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("OnError got %v, want context.DeadlineExceeded", got)
	}
	if n := after.Load(); n != 1 {
		t.Fatal("the worker was not freed after the timeout")
	}
	if s := p.Stats(); s.Failed != 1 || s.Succeeded != 1 || s.Timeouts != 1 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestTimedOutAttemptIsRetriedWithFreshDeadline(t *testing.T) {
	p := New(Options{
		Workers:     1,
		MaxRetries:  2,
		Backoff:     noWait,
		TaskTimeout: 20 * time.Millisecond,
	})
	var calls atomic.Int64
	var secondStartedExpired atomic.Bool
	_ = p.Submit(context.Background(), func(ctx context.Context) error {
		if calls.Add(1) == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		secondStartedExpired.Store(ctx.Err() != nil)
		return nil
	})
	_ = p.Shutdown(context.Background())

	if n := calls.Load(); n != 2 {
		t.Fatalf("task called %d times, want 2", n)
	}
	if secondStartedExpired.Load() {
		t.Fatal("the retry started with an expired context")
	}
	if s := p.Stats(); s.Succeeded != 1 || s.Failed != 0 || s.Retries != 1 || s.Timeouts != 1 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestDeadlineOnlySetWithTaskTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		want    bool
	}{
		{"default", 0, false},
		{"negative", -time.Second, false},
		{"set", time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := New(Options{Workers: 1, TaskTimeout: tc.timeout})
			var has atomic.Bool
			_ = p.Submit(context.Background(), func(ctx context.Context) error {
				_, ok := ctx.Deadline()
				has.Store(ok)
				return nil
			})
			_ = p.Shutdown(context.Background())

			if has.Load() != tc.want {
				t.Fatalf("task context has a deadline: %v, want %v", has.Load(), tc.want)
			}
			if s := p.Stats(); s.Timeouts != 0 {
				t.Fatalf("unexpected stats: %+v", s)
			}
		})
	}
}

func TestShutdownTimeoutIsNotCountedAsTaskTimeout(t *testing.T) {
	p := New(Options{Workers: 1, TaskTimeout: time.Minute})
	started := make(chan struct{})
	_ = p.Submit(context.Background(), func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := p.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
	if s := p.Stats(); s.Failed != 1 || s.Timeouts != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestWaitOnIdlePoolReturnsAtOnce(t *testing.T) {
	p := New(Options{})
	defer p.Shutdown(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Wait(ctx); err != nil {
		t.Fatalf("Wait on an idle pool: %v", err)
	}
}

func TestWaitFinishesBatchAndPoolStaysOpen(t *testing.T) {
	p := New(Options{Workers: 4, QueueSize: 8})
	var done atomic.Int64
	work := func(context.Context) error {
		time.Sleep(time.Millisecond)
		done.Add(1)
		return nil
	}

	for batch := 1; batch <= 2; batch++ {
		for i := 0; i < 40; i++ {
			if err := p.Submit(context.Background(), work); err != nil {
				t.Fatalf("batch %d submit: %v", batch, err)
			}
		}
		if err := p.Wait(context.Background()); err != nil {
			t.Fatalf("batch %d wait: %v", batch, err)
		}
		if got, want := done.Load(), int64(40*batch); got != want {
			t.Fatalf("after batch %d: %d tasks done, want %d", batch, got, want)
		}
		if n := p.Pending(); n != 0 {
			t.Fatalf("after batch %d: Pending() = %d, want 0", batch, n)
		}
	}

	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if s := p.Stats(); s.Submitted != 80 || s.Succeeded != 80 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestWaitCoversTasksSubmittedByTasks(t *testing.T) {
	p := New(Options{Workers: 2, QueueSize: 4})
	defer p.Shutdown(context.Background())

	var childDone atomic.Bool
	_ = p.Submit(context.Background(), func(ctx context.Context) error {
		return p.Submit(ctx, func(context.Context) error {
			time.Sleep(20 * time.Millisecond)
			childDone.Store(true)
			return nil
		})
	})

	if err := p.Wait(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if !childDone.Load() {
		t.Fatal("Wait returned before the task submitted from inside a task finished")
	}
}

func TestWaitHonoursContext(t *testing.T) {
	p := New(Options{Workers: 1, QueueSize: 1})
	release := blockWorker(t, p)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := p.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
	if n := p.Pending(); n != 1 {
		t.Fatalf("Pending() = %d, want 1 (the blocked task)", n)
	}

	close(release)
	if err := p.Wait(context.Background()); err != nil {
		t.Fatalf("wait after release: %v", err)
	}
	_ = p.Shutdown(context.Background())
}

func TestRejectedSubmitsAreNotPending(t *testing.T) {
	p := New(Options{Workers: 1, QueueSize: 1})
	release := blockWorker(t, p)
	if err := p.TrySubmit(noop); err != nil {
		t.Fatalf("fill queue: %v", err)
	}

	if err := p.TrySubmit(noop); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("got %v, want ErrQueueFull", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := p.Submit(ctx, noop); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
	if n := p.Pending(); n != 2 {
		t.Fatalf("Pending() = %d, want 2 (one running, one queued)", n)
	}

	close(release)
	if err := p.Wait(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}
	_ = p.Shutdown(context.Background())
}

func TestWaitReturnsAfterShutdownDropsQueue(t *testing.T) {
	p := New(Options{Workers: 1, QueueSize: 2})
	started := make(chan struct{})
	_ = p.Submit(context.Background(), func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	<-started
	_ = p.Submit(context.Background(), noop) // will be dropped

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_ = p.Shutdown(ctx)

	if err := p.Wait(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if n := p.Pending(); n != 0 {
		t.Fatalf("Pending() = %d after shutdown, want 0", n)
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
