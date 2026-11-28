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
