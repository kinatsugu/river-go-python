// Package jobs は、このリポジトリで使うジョブの「引数」と「処理（ワーカー）」をまとめたものです。
//
// River ではジョブを kind（種類名）で見分けます。Python から入れたジョブも、
// kind と JSON の形さえ合っていれば、ここで定義した Go のワーカーが処理します。
package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

// ---- send_receipt: 注文の領収書メールを送る（ふりをする） ----

// SendReceiptArgs は注文IDだけを持ちます。注文の中身はDBから読み直します。
type SendReceiptArgs struct {
	OrderID int64 `json:"order_id"`
}

func (SendReceiptArgs) Kind() string { return "send_receipt" }

// SendReceiptWorker は orders.receipt_sent を true にし、
// 同じトランザクションの中でジョブも「完了」にします（JobCompleteTx）。
// こうすると「更新はしたのにジョブが未完了のまま」というズレが起きません。
type SendReceiptWorker struct {
	river.WorkerDefaults[SendReceiptArgs]
	Pool *pgxpool.Pool
}

func (w *SendReceiptWorker) Work(ctx context.Context, job *river.Job[SendReceiptArgs]) error {
	tx, err := w.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	tag, err := tx.Exec(ctx, `UPDATE orders SET receipt_sent = true WHERE id = $1`, job.Args.OrderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		// 注文が無いなら何度やり直しても無駄なので、リトライせずに取り消す。
		return river.JobCancel(fmt.Errorf("order %d not found", job.Args.OrderID))
	}

	if _, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ---- flaky: 決まった回数だけ失敗してから成功する ----

// FlakyArgs の FailTimes 回目までは失敗し、その次で成功します。リトライの確認用です。
type FlakyArgs struct {
	FailTimes int `json:"fail_times"`
}

func (FlakyArgs) Kind() string { return "flaky" }

type FlakyWorker struct {
	river.WorkerDefaults[FlakyArgs]
}

func (w *FlakyWorker) Work(ctx context.Context, job *river.Job[FlakyArgs]) error {
	if job.Attempt <= job.Args.FailTimes {
		return fmt.Errorf("attempt %d: temporary failure", job.Attempt)
	}
	return nil
}

// NextRetry は既定（attempt^4 秒の指数バックオフ）を、検証用に 100ms 固定へ短くします。
func (w *FlakyWorker) NextRetry(*river.Job[FlakyArgs]) time.Time {
	return time.Now().Add(100 * time.Millisecond)
}

// ---- wait_for_stock: 在庫が入るまで「後回し」にする ----

// WaitForStockArgs は、在庫がまだ無いときに JobSnooze で後回しにする例です。
// snooze はエラー扱いにならないので、リトライ回数を消費しません。
type WaitForStockArgs struct {
	Item string `json:"item"`
}

func (WaitForStockArgs) Kind() string { return "wait_for_stock" }

type WaitForStockWorker struct {
	river.WorkerDefaults[WaitForStockArgs]
	// InStock は在庫があるかを返します。テストで差し替えられるよう関数にしています。
	InStock func(item string) bool
}

func (w *WaitForStockWorker) Work(ctx context.Context, job *river.Job[WaitForStockArgs]) error {
	if !w.InStock(job.Args.Item) {
		return river.JobSnooze(100 * time.Millisecond)
	}
	return nil
}

// ---- monthly_report: 途中で止まっても続きから再開できるジョブ ----

// MonthlyReportArgs は3ステップの集計ジョブです。ResumableStep で区切ると、
// 2つ目で失敗しても、次の実行では1つ目を飛ばして2つ目からやり直します。
type MonthlyReportArgs struct {
	Month string `json:"month"`
}

func (MonthlyReportArgs) Kind() string { return "monthly_report" }

type MonthlyReportWorker struct {
	river.WorkerDefaults[MonthlyReportArgs]
	// Ran は実行したステップ名を記録します（検証用）。
	Ran func(step string)
	// FailOnce が true なら、"aggregate" ステップを1回目だけ失敗させます。
	FailOnce bool
}

var errTemporary = errors.New("temporary failure")

func (w *MonthlyReportWorker) Work(ctx context.Context, job *river.Job[MonthlyReportArgs]) error {
	river.ResumableStep(ctx, "fetch", nil, func(ctx context.Context) error {
		w.Ran("fetch")
		return nil
	})
	river.ResumableStep(ctx, "aggregate", nil, func(ctx context.Context) error {
		w.Ran("aggregate")
		if w.FailOnce && job.Attempt == 1 {
			return errTemporary
		}
		return nil
	})
	river.ResumableStep(ctx, "publish", nil, func(ctx context.Context) error {
		w.Ran("publish")
		return nil
	})
	return nil
}

func (w *MonthlyReportWorker) NextRetry(*river.Job[MonthlyReportArgs]) time.Time {
	return time.Now().Add(100 * time.Millisecond)
}

// ---- noop: 何もしない（ベンチマーク用） ----

type NoopArgs struct {
	N int `json:"n"`
}

func (NoopArgs) Kind() string { return "noop" }

type NoopWorker struct {
	river.WorkerDefaults[NoopArgs]
}

func (w *NoopWorker) Work(context.Context, *river.Job[NoopArgs]) error { return nil }

// ---- 共通 ----

// InsertOrder は注文を1件作り、同じトランザクションで領収書ジョブを入れます。
// コミットに失敗すれば注文もジョブも残りません（トランザクショナル・エンキュー）。
func InsertOrder(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], item string) (int64, error) {
	var id int64
	if err := tx.QueryRow(ctx, `INSERT INTO orders (item) VALUES ($1) RETURNING id`, item).Scan(&id); err != nil {
		return 0, err
	}
	if _, err := client.InsertTx(ctx, tx, SendReceiptArgs{OrderID: id}, nil); err != nil {
		return 0, err
	}
	return id, nil
}
