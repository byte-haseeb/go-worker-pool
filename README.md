# go-worker-pool

[![ci](https://github.com/byte-haseeb/go-worker-pool/actions/workflows/ci.yml/badge.svg)](https://github.com/byte-haseeb/go-worker-pool/actions/workflows/ci.yml)

A small worker pool for Go with no dependencies: a fixed number of workers, a bounded queue, retries with backoff, and a shutdown that finishes queued work.

I wrote this from scratch as a public example of how I handle bounded concurrency in Go. The worker pools I've built in production are in client code under NDA.

## Why a bounded queue

An unbounded queue hides problems: when producers outrun workers, memory grows until something falls over. With a bounded queue you have to decide what happens under load:

- `Submit` waits for a free slot (backpressure), and stops waiting when your context ends.
- `TrySubmit` returns `ErrQueueFull` straight away, so the caller can shed load or reply "try later".

## Usage

```go
pool := workerpool.New(workerpool.Options{
    Workers:     8,
    QueueSize:   100,
    MaxRetries:  3,                                    // retry failures up to 3 times
    TaskTimeout: 5 * time.Second,                      // cancel any attempt that runs longer
    OnError:     func(err error) { log.Println(err) }, // called once per task that finally fails
})

err := pool.Submit(ctx, func(ctx context.Context) error {
    return sendWebhook(ctx, event)
})

// Between batches: wait until nothing is queued or running. The pool stays open.
_ = pool.Wait(ctx)

// On shutdown: stop taking work, finish what's queued, give up after 10s.
shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
_ = pool.Shutdown(shutdownCtx)

fmt.Printf("%+v\n", pool.Stats()) // {Submitted Succeeded Failed Retries Timeouts}
```

## Behaviour worth knowing

| Case | What happens |
|---|---|
| Task returns an error | Retried up to `MaxRetries` times with exponential backoff (50ms, 100ms, ... capped at 2s by default). |
| Error wrapped with `workerpool.Permanent(err)` | Not retried. Use it for bad input, where retrying can't help. |
| An attempt runs longer than `TaskTimeout` | Its context is cancelled with `context.DeadlineExceeded`. If the task returns an error, that counts as a failed attempt, so it is retried with a fresh deadline and shows up in `Stats().Timeouts`. Off by default. |
| Task ignores its context | The pool can't stop a goroutine from outside, so the task keeps its worker until it returns. Pass `ctx` to every network and database call. |
| Task panics | Recovered and counted as a permanent failure. The worker keeps going. |
| `Wait(ctx)` | Returns once no task is queued or running, and leaves the pool open for more work. A task submitted from inside another task is counted before its parent finishes, so `Wait` covers it too. If other goroutines keep submitting, `Wait` may never see the pool empty. `Pending()` gives the current count. |
| `Shutdown` finishes in time | Every queued task runs, then the workers exit. |
| `Shutdown` context ends first | Running tasks get a cancelled context, tasks still in the queue are dropped as failed, and `Shutdown` returns `ctx.Err()`. |
| Submit after `Shutdown` | `ErrClosed`. |

## Tests

```
go test -race ./...
go test -run='^$' -bench=. ./...
```

The tests cover bounded concurrency, retries, permanent errors, panics, per-task timeouts, waiting between batches, a full queue, context timeouts and shutdown. CI runs them with the race detector on every push.

## License

MIT
