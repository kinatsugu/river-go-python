// bench は「まとめて入れる速さ」と「処理する速さ」をざっくり測ります。
//
//	go run ./cmd/bench -n 20000
//
// 中身が空のジョブ（noop）を使うので、River そのもののオーバーヘッドが見えます。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/kinatsugu/river-go-python/go/internal/jobs"
	"github.com/kinatsugu/river-go-python/go/internal/riverapp"
)

func main() {
	n := flag.Int("n", 20000, "ジョブ数")
	maxWorkers := flag.Int("max-workers", 100, "同時に処理するジョブ数の上限")
	flag.Parse()

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, riverapp.DatabaseURL())
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := riverapp.Migrate(ctx, pool); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE river_job`); err != nil {
		log.Fatal(err)
	}

	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.NoopWorker{})
	client, err := riverapp.NewClient(pool, workers, *maxWorkers)
	if err != nil {
		log.Fatal(err)
	}

	// 1. まとめて入れる（InsertMany）
	params := make([]river.InsertManyParams, *n)
	for i := range params {
		params[i] = river.InsertManyParams{Args: jobs.NoopArgs{N: i}}
	}
	start := time.Now()
	if _, err := client.InsertMany(ctx, params); err != nil {
		log.Fatal(err)
	}
	report("Go insert_many", *n, time.Since(start))

	// 2. 1件ずつ入れる（Insert）。件数が多いと遅いので 1/10 で測る
	single := *n / 10
	start = time.Now()
	for i := range single {
		if _, err := client.Insert(ctx, jobs.NoopArgs{N: i}, nil); err != nil {
			log.Fatal(err)
		}
	}
	report("Go insert (1件ずつ)", single, time.Since(start))

	// 3. 全部処理し終わるまでの時間
	total := *n + single
	completed := make(chan struct{}, total)
	sub, cancel := client.Subscribe(river.EventKindJobCompleted)
	defer cancel()
	go func() {
		for range sub {
			completed <- struct{}{}
		}
	}()

	start = time.Now()
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	for range total {
		<-completed
	}
	report(fmt.Sprintf("Go worker (max_workers=%d)", *maxWorkers), total, time.Since(start))

	if err := client.Stop(ctx); err != nil {
		log.Fatal(err)
	}
}

func report(name string, n int, d time.Duration) {
	fmt.Printf("| %s | %d | %.2fs | %.0f jobs/s |\n", name, n, d.Seconds(), float64(n)/d.Seconds())
}
