// Package riverapp は DB 接続・マイグレーション・River クライアント作成をまとめたものです。
package riverapp

import (
	"context"
	_ "embed"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"github.com/kinatsugu/river-go-python/go/internal/jobs"
)

// DatabaseURL は環境変数 DATABASE_URL を返します。無ければローカルの compose の値を使います。
func DatabaseURL() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return "postgres://postgres:postgres@localhost:5432/river?sslmode=disable"
}

// AppSchema はアプリ側のテーブル定義です。
//
//go:embed app_schema.sql
var AppSchema string

// Migrate は River のテーブルとアプリのテーブルを作ります。何度実行しても大丈夫です。
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	migrator, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		return err
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return err
	}
	_, err = pool.Exec(ctx, AppSchema)
	return err
}

// DefaultWorkers は本番用（cmd/worker）のワーカー一式を登録します。
func DefaultWorkers(pool *pgxpool.Pool) *river.Workers {
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.SendReceiptWorker{Pool: pool})
	river.AddWorker(workers, &jobs.FlakyWorker{})
	river.AddWorker(workers, &jobs.WaitForStockWorker{InStock: func(string) bool { return true }})
	river.AddWorker(workers, &jobs.MonthlyReportWorker{Ran: func(string) {}})
	river.AddWorker(workers, &jobs.NoopWorker{})
	return workers
}

// NewClient はジョブを処理できる River クライアントを作ります。
// workers が nil なら「入れるだけ」のクライアントになります。
func NewClient(pool *pgxpool.Pool, workers *river.Workers, maxWorkers int) (*river.Client[pgx.Tx], error) {
	cfg := &river.Config{Workers: workers}
	if workers != nil {
		cfg.Queues = map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: maxWorkers},
		}
	}
	return river.NewClient(riverpgxv5.New(pool), cfg)
}
