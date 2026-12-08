package workerpool_test

import (
	"context"
	"fmt"
	"sync/atomic"

	workerpool "github.com/byte-haseeb/go-worker-pool"
)

func Example() {
	pool := workerpool.New(workerpool.Options{Workers: 3, MaxRetries: 2})

	var total atomic.Int64
	for i := 1; i <= 10; i++ {
		n := int64(i)
		_ = pool.Submit(context.Background(), func(ctx context.Context) error {
			total.Add(n)
			return nil
		})
	}

	_ = pool.Shutdown(context.Background())
	fmt.Println("sum:", total.Load(), "succeeded:", pool.Stats().Succeeded)
	// Output: sum: 55 succeeded: 10
}

// Wait lets one pool handle several batches in a row without closing it.
func ExamplePool_Wait() {
	pool := workerpool.New(workerpool.Options{Workers: 3})
	defer pool.Shutdown(context.Background())

	var done atomic.Int64
	for batch := 1; batch <= 2; batch++ {
		for i := 0; i < 5; i++ {
			_ = pool.Submit(context.Background(), func(ctx context.Context) error {
				done.Add(1)
				return nil
			})
		}
		_ = pool.Wait(context.Background())
		fmt.Println("batch", batch, "done:", done.Load())
	}
	// Output:
	// batch 1 done: 5
	// batch 2 done: 10
}
