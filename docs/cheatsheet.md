# River 早見表（Go / Python）

Python のクライアントは「ジョブを入れる」ことしかできません。
「処理する」側の項目は Go だけです。

## 準備

| やること | Go | Python |
|---|---|---|
| インストール | `go get github.com/riverqueue/river github.com/riverqueue/river/riverdriver/riverpgxv5` | `uv add riverqueue "sqlalchemy[asyncio]" psycopg`（重複防止を使うなら GitHub の main 版） |
| テーブルを作る | `rivermigrate.New(riverpgxv5.New(pool), nil)` → `Migrate(ctx, rivermigrate.DirectionUp, nil)` | なし（Go か `river migrate-up` コマンドで作る） |
| クライアントを作る | `river.NewClient(riverpgxv5.New(pool), &river.Config{...})` | `riverqueue.Client(riversqlalchemy.Driver(engine))` |
| asyncio 版 | なし（goroutine で十分） | `riverqueue.AsyncClient(riversqlalchemy.AsyncDriver(async_engine))`（asyncpg を使う） |

## ジョブの引数を定義する

kind と JSON のキーを、両方の言語でそろえます。

```go
type SendReceiptArgs struct {
	OrderID int64 `json:"order_id"`
}

func (SendReceiptArgs) Kind() string { return "send_receipt" }
```

```python
@dataclass
class SendReceiptArgs:
    order_id: int
    kind: str = "send_receipt"

    def to_json(self) -> str:
        return json.dumps({"order_id": self.order_id})
```

## ジョブを入れる

| やること | Go | Python |
|---|---|---|
| 1件入れる | `client.Insert(ctx, args, nil)` | `client.insert(args)` |
| トランザクションの中で入れる | `client.InsertTx(ctx, tx, args, nil)` | `client.insert_tx(conn, args)` |
| まとめて入れる | `client.InsertMany(ctx, []river.InsertManyParams{{Args: a}})` | `client.insert_many([a, b, c])` |
| 優先度（1が最優先〜4） | `&river.InsertOpts{Priority: 1}` | `InsertOpts(priority=1)` |
| キューを指定 | `&river.InsertOpts{Queue: "email"}` | `InsertOpts(queue="email")` |
| 時刻を指定して後で動かす | `&river.InsertOpts{ScheduledAt: t}` | `InsertOpts(scheduled_at=t)` |
| 最大試行回数 | `&river.InsertOpts{MaxAttempts: 3}` | `InsertOpts(max_attempts=3)` |
| 同じ引数のジョブを二重に入れない | `UniqueOpts: river.UniqueOpts{ByArgs: true}` | `unique_opts=UniqueOpts(by_args=True)` |
| 一定期間に1つだけ | `UniqueOpts: river.UniqueOpts{ByPeriod: time.Hour}` | `UniqueOpts(by_period=3600)` |
| 重複でスキップされたか | `res.UniqueSkippedAsDuplicate` | `res.unique_skipped_as_duplicated` |
| 引数の型に既定のオプションを持たせる | `func (A) InsertOpts() river.InsertOpts` | `def insert_opts(self) -> InsertOpts` |

Go と Python では重複判定のキーが一致しません。
重複を防ぎたいジョブは、どちらか一方の言語からだけ入れてください。

## ジョブを処理する（Go だけ）

| やること | 書き方 |
|---|---|
| ワーカーを書く | `river.WorkerDefaults[T]` を埋め込み、`Work(ctx, job *river.Job[T]) error` を書く |
| 関数で手軽に書く | `river.WorkFunc(func(ctx, job *river.Job[T]) error {...})` |
| 登録する | `river.AddWorker(workers, &MyWorker{})` |
| 同時実行数 | `Queues: map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 100}}` |
| 起動・停止 | `client.Start(ctx)` / `client.Stop(ctx)`（処理中のジョブを待ってから止まる） |
| 失敗してリトライ | `return err`（既定は attempt⁴ 秒あと） |
| リトライ間隔を変える | `func (w *W) NextRetry(job) time.Time` |
| リトライせずにやめる | `return river.JobCancel(err)` |
| 後回しにする（失敗にしない） | `return river.JobSnooze(30 * time.Second)` |
| 更新とジョブ完了を同時に確定 | `river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)` |
| 途中から再開できるようにする | `river.ResumableStep(ctx, "step名", nil, func(ctx) error {...})` |
| 定期実行 | `PeriodicJobs: []*river.PeriodicJob{river.NewPeriodicJob(river.PeriodicInterval(time.Hour), ...)}` |
| タイムアウト | `func (w *W) Timeout(job) time.Duration` |

## ジョブの状態

| 状態 | 意味 |
|---|---|
| `available` | すぐ処理できる |
| `scheduled` | 予定時刻を待っている |
| `running` | 処理中 |
| `retryable` | 失敗して、リトライ待ち |
| `completed` | 成功した |
| `cancelled` | `JobCancel` などで取り消された |
| `discarded` | 最大試行回数を超えて破棄された |
