// worker は River のジョブを処理し続けます。Python が入れたジョブもここで処理されます。
//
//	go run ./cmd/worker                  # Ctrl+C で止まるまで動く
//	go run ./cmd/worker -exit-when-idle  # 処理待ちのジョブが無くなったら終わる（E2E 用）
package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kinatsugu/river-go-python/go/internal/riverapp"
)

func main() {
	exitWhenIdle := flag.Bool("exit-when-idle", false, "処理待ちのジョブが無くなったら終了する")
	maxWorkers := flag.Int("max-workers", 50, "同時に処理するジョブ数の上限")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, riverapp.DatabaseURL())
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	client, err := riverapp.NewClient(pool, riverapp.DefaultWorkers(pool), *maxWorkers)
	if err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	log.Println("worker started")

	if *exitWhenIdle {
		waitUntilIdle(ctx, pool)
	} else {
		<-ctx.Done()
	}

	// 処理中のジョブが終わるのを待ってから止める（グレースフルシャットダウン）。
	stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Stop(stopCtx); err != nil {
		log.Fatal(err)
	}
	log.Println("worker stopped")
}

// waitUntilIdle は、すぐ処理できる状態のジョブ（available / running / retryable）が
// 0 件になるまで待ちます。
func waitUntilIdle(ctx context.Context, pool *pgxpool.Pool) {
	for {
		var n int
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM river_job WHERE state IN ('available', 'running', 'retryable')`).Scan(&n)
		if err != nil {
			log.Fatal(err)
		}
		if n == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}
