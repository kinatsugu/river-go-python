package jobs_test

// これらのテストは本物の PostgreSQL を使います。
// DATABASE_URL が無ければ compose の既定値（localhost:5432）につなぎます。
// 同じ DB を共有するので、テストは順番に実行してください（go test -p 1）。

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"github.com/kinatsugu/river-go-python/go/internal/jobs"
	"github.com/kinatsugu/river-go-python/go/internal/riverapp"
)

// setup はテーブルを作り直し、空の状態から始めます。
func setup(t *testing.T) (context.Context, *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, riverapp.DatabaseURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := riverapp.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE river_job, orders RESTART IDENTITY`); err != nil {
		t.Fatal(err)
	}
	return ctx, pool
}

// startClient はワーカー付きのクライアントを起動し、テスト終了時に止めます。
// 取りに行く間隔を短くして、テストを速くしています。
func startClient(t *testing.T, pool *pgxpool.Pool, workers *river.Workers, periodic ...*river.PeriodicJob) *river.Client[pgx.Tx] {
	t.Helper()
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		FetchCooldown:     10 * time.Millisecond,
		FetchPollInterval: 50 * time.Millisecond,
		PeriodicJobs:      periodic,
		Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 10}},
		TestOnly:          true,
		Workers:           workers,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Stop(ctx)
	})
	return client
}

// waitForState はジョブが want の状態になるまで待ち、そのときの行を返します。
func waitForState(t *testing.T, client *river.Client[pgx.Tx], id int64, want rivertype.JobState) *rivertype.JobRow {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		job, err := client.JobGet(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if job.State == want {
			return job
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %d: state = %s, want %s", id, job.State, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func count(t *testing.T, pool *pgxpool.Pool, sql string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), sql).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// 1. 注文とジョブを同じトランザクションで入れると、ロールバックで両方とも消える。
func TestTransactionalEnqueue_RollbackLeavesNothing(t *testing.T) {
	ctx, pool := setup(t)
	client, err := riverapp.NewClient(pool, nil, 0)
	if err != nil {
		t.Fatal(err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobs.InsertOrder(ctx, tx, client, "coffee beans"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	if n := count(t, pool, `SELECT count(*) FROM orders`); n != 0 {
		t.Errorf("orders = %d, want 0", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM river_job`); n != 0 {
		t.Errorf("river_job = %d, want 0", n)
	}
}

// 2. コミットすればワーカーが処理し、注文の更新とジョブの完了が同時に確定する。
func TestTransactionalEnqueue_CommitThenWorked(t *testing.T) {
	ctx, pool := setup(t)
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.SendReceiptWorker{Pool: pool})
	client := startClient(t, pool, workers)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	orderID, err := jobs.InsertOrder(ctx, tx, client, "coffee beans")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	waitForState(t, client, 1, rivertype.JobStateCompleted)
	var sent bool
	if err := pool.QueryRow(ctx, `SELECT receipt_sent FROM orders WHERE id = $1`, orderID).Scan(&sent); err != nil {
		t.Fatal(err)
	}
	if !sent {
		t.Error("receipt_sent = false, want true")
	}
}

// 3. 失敗したジョブは自動でリトライされる。2回失敗 → 3回目で成功。
func TestRetry_SucceedsOnThirdAttempt(t *testing.T) {
	ctx, pool := setup(t)
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.FlakyWorker{})
	client := startClient(t, pool, workers)

	res, err := client.Insert(ctx, jobs.FlakyArgs{FailTimes: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	job := waitForState(t, client, res.Job.ID, rivertype.JobStateCompleted)
	if job.Attempt != 3 {
		t.Errorf("attempt = %d, want 3", job.Attempt)
	}
	if len(job.Errors) != 2 {
		t.Errorf("errors = %d, want 2 (1回ごとのエラーが記録される)", len(job.Errors))
	}
}

// 4. 最大試行回数を超えたら discarded（破棄）になり、それ以上は動かない。
func TestRetry_DiscardedAfterMaxAttempts(t *testing.T) {
	ctx, pool := setup(t)
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.FlakyWorker{})
	client := startClient(t, pool, workers)

	res, err := client.Insert(ctx, jobs.FlakyArgs{FailTimes: 10}, &river.InsertOpts{MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	job := waitForState(t, client, res.Job.ID, rivertype.JobStateDiscarded)
	if job.Attempt != 3 {
		t.Errorf("attempt = %d, want 3", job.Attempt)
	}
}

// 5. JobCancel を返すとリトライせずに cancelled になる（存在しない注文など）。
func TestCancel_MissingOrder(t *testing.T) {
	ctx, pool := setup(t)
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.SendReceiptWorker{Pool: pool})
	client := startClient(t, pool, workers)

	res, err := client.Insert(ctx, jobs.SendReceiptArgs{OrderID: 999}, nil)
	if err != nil {
		t.Fatal(err)
	}
	job := waitForState(t, client, res.Job.ID, rivertype.JobStateCancelled)
	if job.Attempt != 1 {
		t.Errorf("attempt = %d, want 1", job.Attempt)
	}
}

// 6. JobSnooze で後回しにしたジョブは、エラーを残さずに後で完了する。
func TestSnooze_WaitsWithoutError(t *testing.T) {
	ctx, pool := setup(t)
	var calls atomic.Int32
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.WaitForStockWorker{
		InStock: func(string) bool { return calls.Add(1) >= 3 }, // 3回目で入荷
	})
	client := startClient(t, pool, workers)

	res, err := client.Insert(ctx, jobs.WaitForStockArgs{Item: "matcha"}, &river.InsertOpts{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	job := waitForState(t, client, res.Job.ID, rivertype.JobStateCompleted)
	if got := calls.Load(); got != 3 {
		t.Errorf("calls = %d, want 3", got)
	}
	if len(job.Errors) != 0 {
		t.Errorf("errors = %d, want 0（snooze は失敗扱いにならない）", len(job.Errors))
	}
}

// 7. ResumableStep で区切ると、失敗後のやり直しで完了済みのステップを飛ばす。
func TestResumable_SkipsFinishedSteps(t *testing.T) {
	ctx, pool := setup(t)
	var mu sync.Mutex
	var ran []string
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.MonthlyReportWorker{
		FailOnce: true,
		Ran: func(step string) {
			mu.Lock()
			defer mu.Unlock()
			ran = append(ran, step)
		},
	})
	client := startClient(t, pool, workers)

	res, err := client.Insert(ctx, jobs.MonthlyReportArgs{Month: "2026-11"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitForState(t, client, res.Job.ID, rivertype.JobStateCompleted)

	mu.Lock()
	defer mu.Unlock()
	want := []string{"fetch", "aggregate", "aggregate", "publish"} // fetch は1回だけ
	if !slices.Equal(ran, want) {
		t.Errorf("ran = %v, want %v", ran, want)
	}
}

// 8. UniqueOpts.ByArgs を付けると、同じ引数のジョブは2つ目が入らない。
func TestUnique_ByArgs(t *testing.T) {
	ctx, pool := setup(t)
	client, err := riverapp.NewClient(pool, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	opts := &river.InsertOpts{UniqueOpts: river.UniqueOpts{ByArgs: true}}

	first, err := client.Insert(ctx, jobs.MonthlyReportArgs{Month: "2026-11"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Insert(ctx, jobs.MonthlyReportArgs{Month: "2026-11"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	other, err := client.Insert(ctx, jobs.MonthlyReportArgs{Month: "2026-10"}, opts)
	if err != nil {
		t.Fatal(err)
	}

	if !second.UniqueSkippedAsDuplicate || second.Job.ID != first.Job.ID {
		t.Errorf("2つ目が重複として扱われていない: %+v", second)
	}
	if other.UniqueSkippedAsDuplicate {
		t.Error("別の月まで重複扱いになった")
	}
}

// 9. ScheduledAt を付けると、その時刻までは動かない。
func TestScheduled_RunsAfterTime(t *testing.T) {
	ctx, pool := setup(t)
	workers := river.NewWorkers()
	river.AddWorker(workers, &jobs.NoopWorker{})
	client := startClient(t, pool, workers)

	runAt := time.Now().Add(1500 * time.Millisecond)
	res, err := client.Insert(ctx, jobs.NoopArgs{N: 1}, &river.InsertOpts{ScheduledAt: runAt})
	if err != nil {
		t.Fatal(err)
	}
	if res.Job.State != rivertype.JobStateScheduled {
		t.Fatalf("state = %s, want scheduled", res.Job.State)
	}

	job := waitForState(t, client, res.Job.ID, rivertype.JobStateCompleted)
	if job.AttemptedAt.Before(runAt) {
		t.Errorf("attempted_at %v は予定時刻 %v より前", job.AttemptedAt, runAt)
	}
}

// 10. PeriodicJobs で cron のような定期実行ができる（Go 側だけの機能）。
func TestPeriodic_RunsRepeatedly(t *testing.T) {
	_, pool := setup(t)
	var runs atomic.Int32
	workers := river.NewWorkers()
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, job *river.Job[jobs.NoopArgs]) error {
		runs.Add(1)
		return nil
	}))
	startClient(t, pool, workers, river.NewPeriodicJob(
		river.PeriodicInterval(300*time.Millisecond),
		func() (river.JobArgs, *river.InsertOpts) { return jobs.NoopArgs{}, nil },
		&river.PeriodicJobOpts{RunOnStart: true},
	))

	deadline := time.Now().Add(10 * time.Second)
	for runs.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("runs = %d, want >= 3", runs.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
}
