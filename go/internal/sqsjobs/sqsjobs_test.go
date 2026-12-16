package sqsjobs_test

// これらのテストは AWS Emulator（SQS）と PostgreSQL を使います。
// AWS_ENDPOINT_URL が無いとき（ふつうの go test）は飛ばします。
// River 版のテスト（internal/jobs/jobs_test.go）と同じことを、SQS で試して比べます。

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kinatsugu/river-go-python/go/internal/riverapp"
	"github.com/kinatsugu/river-go-python/go/internal/sqsjobs"
)

func sqsClient(t *testing.T) *sqs.Client {
	t.Helper()
	if os.Getenv("AWS_ENDPOINT_URL") == "" {
		t.Skip("AWS_ENDPOINT_URL が未設定なので飛ばします（AWS Emulator を起動して設定すると動きます）")
	}
	cfg, err := config.LoadDefaultConfig(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return sqs.NewFromConfig(cfg)
}

// newQueue はテストごとに別名のキューを作ります。
func newQueue(t *testing.T, c *sqs.Client, attrs map[string]string) string {
	t.Helper()
	name := fmt.Sprintf("t%d", time.Now().UnixNano())
	if attrs[string(types.QueueAttributeNameFifoQueue)] == "true" {
		name += ".fifo"
	}
	url, err := sqsjobs.EnsureQueue(t.Context(), c, name, attrs)
	if err != nil {
		t.Fatal(err)
	}
	return url
}

func setupDB(t *testing.T) *pgxpool.Pool {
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
	if err := sqsjobs.MigrateOutbox(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE orders, sqs_outbox RESTART IDENTITY`); err != nil {
		t.Fatal(err)
	}
	return pool
}

// receiveAll はキューにいまあるメッセージを全部受け取って本文を返します（消さない）。
func receiveAll(t *testing.T, c *sqs.Client, url string) []string {
	t.Helper()
	out, err := c.ReceiveMessage(t.Context(), &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(url), MaxNumberOfMessages: 10, WaitTimeSeconds: 1, VisibilityTimeout: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	var bodies []string
	for _, m := range out.Messages {
		bodies = append(bodies, aws.ToString(m.Body))
	}
	return bodies
}

func countOrders(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM orders`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// River 1 と比べる: 注文を保存するトランザクションの中で送ると、ロールバックしてもメッセージは残る。
func TestDualWrite_RollbackStillLeavesMessage(t *testing.T) {
	c := sqsClient(t)
	pool := setupDB(t)
	ctx := t.Context()
	url := newQueue(t, c, nil)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var id int64
	if err := tx.QueryRow(ctx, `INSERT INTO orders (item) VALUES ('tea') RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if err := sqsjobs.SendReceipt(ctx, c, url, id); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	if n := countOrders(t, pool); n != 0 {
		t.Fatalf("注文はロールバックで消えるはず: %d 件", n)
	}
	if got := receiveAll(t, c, url); len(got) != 1 {
		t.Fatalf("メッセージは SQS に残る（存在しない注文のメッセージ）: %v", got)
	}
}

// 逆に、注文を保存したあと送信だけ失敗すると、メッセージが無いまま注文だけが残る。
// （送信の失敗は、存在しないキューに送ることで起こす）
func TestDualWrite_CommitThenSendFails(t *testing.T) {
	c := sqsClient(t)
	pool := setupDB(t)
	ctx := t.Context()
	url := newQueue(t, c, nil)
	broken := url + "-does-not-exist"

	var id int64
	if err := pool.QueryRow(ctx, `INSERT INTO orders (item) VALUES ('tea') RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if err := sqsjobs.SendReceipt(ctx, c, broken, id); err == nil {
		t.Fatal("存在しないキューへの送信は失敗するはず")
	}
	if n := countOrders(t, pool); n != 1 {
		t.Fatalf("注文は残る: %d 件", n)
	}
	if got := receiveAll(t, c, url); len(got) != 0 {
		t.Fatalf("メッセージは無い: %v", got)
	}
}

// Outbox パターンなら、ロールバックで両方消え、コミットすればリレーが送る。
func TestOutbox_KeepsOrderAndMessageTogether(t *testing.T) {
	c := sqsClient(t)
	pool := setupDB(t)
	ctx := t.Context()
	url := newQueue(t, c, nil)

	// ロールバック: 注文も、送るべきメッセージも残らない。
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqsjobs.CreateOrderWithOutbox(ctx, tx, url, "tea"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := sqsjobs.RelayOutbox(ctx, pool, c); err != nil || n != 0 {
		t.Fatalf("送るものは無い: n=%d err=%v", n, err)
	}

	// コミット: リレーが送り、ワーカーが処理する。
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, err := sqsjobs.CreateOrderWithOutbox(ctx, tx, url, "tea")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := sqsjobs.RelayOutbox(ctx, pool, c); err != nil || n != 1 {
		t.Fatalf("1件送るはず: n=%d err=%v", n, err)
	}
	w := &sqsjobs.Worker{Client: c, QueueURL: url, Handler: sqsjobs.SendReceiptHandler(pool)}
	if _, err := w.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	var sent bool
	if err := pool.QueryRow(ctx, `SELECT receipt_sent FROM orders WHERE id = $1`, id).Scan(&sent); err != nil {
		t.Fatal(err)
	}
	if !sent {
		t.Fatal("領収書が送られたことになっていない")
	}
}

// River 3 と比べる: 消さなかったメッセージは、可視性タイムアウトのあとでもう一度届く。
// 受け取った回数（ApproximateReceiveCount）が River の Attempt に当たる。
func TestRetry_RedeliveredAfterVisibilityTimeout(t *testing.T) {
	c := sqsClient(t)
	ctx := t.Context()
	url := newQueue(t, c, map[string]string{"VisibilityTimeout": "1"})
	if err := sqsjobs.SendReceipt(ctx, c, url, 1); err != nil {
		t.Fatal(err)
	}

	var counts []int
	w := &sqsjobs.Worker{Client: c, QueueURL: url, Handler: func(_ context.Context, m sqsjobs.Message) error {
		counts = append(counts, m.ReceiveCount)
		if m.ReceiveCount <= 2 {
			return fmt.Errorf("attempt %d: temporary failure", m.ReceiveCount)
		}
		return nil
	}}
	deadline := time.Now().Add(15 * time.Second)
	for len(counts) < 3 && time.Now().Before(deadline) {
		if _, err := w.PollOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(counts) != "[1 2 3]" {
		t.Fatalf("3回目で成功するはず: %v", counts)
	}
	if got := receiveAll(t, c, url); len(got) != 0 {
		t.Fatalf("成功したら消える: %v", got)
	}
}

// River 4 と比べる: 決めた回数を超えたら、デッドレターキュー（DLQ）に移る。
func TestDeadLetter_AfterMaxReceiveCount(t *testing.T) {
	c := sqsClient(t)
	ctx := t.Context()
	dlq := newQueue(t, c, nil)
	attrs, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: aws.String(dlq), AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
	})
	if err != nil {
		t.Fatal(err)
	}
	redrive, _ := json.Marshal(map[string]string{
		"deadLetterTargetArn": attrs.Attributes[string(types.QueueAttributeNameQueueArn)],
		"maxReceiveCount":     "3",
	})
	url := newQueue(t, c, map[string]string{"VisibilityTimeout": "1", "RedrivePolicy": string(redrive)})
	if err := sqsjobs.SendReceipt(ctx, c, url, 1); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	w := &sqsjobs.Worker{Client: c, QueueURL: url, Handler: func(context.Context, sqsjobs.Message) error {
		calls.Add(1)
		return fmt.Errorf("always fails")
	}}
	for i := 0; i < 8; i++ {
		if _, err := w.PollOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n := calls.Load(); n != 3 {
		t.Fatalf("3回受け取ったあと DLQ に移るはず: %d 回", n)
	}
	if got := receiveAll(t, c, dlq); len(got) != 1 {
		t.Fatalf("DLQ に1件あるはず: %v", got)
	}
}

// River 5 と比べる: ErrDrop を返すとリトライせずに消える（JobCancel に当たる）。
// 注文が無いメッセージは、何度やっても無駄なので消す。
func TestDrop_MissingOrder(t *testing.T) {
	c := sqsClient(t)
	pool := setupDB(t)
	ctx := t.Context()
	url := newQueue(t, c, map[string]string{"VisibilityTimeout": "1"})
	if err := sqsjobs.SendReceipt(ctx, c, url, 999); err != nil {
		t.Fatal(err)
	}
	w := &sqsjobs.Worker{Client: c, QueueURL: url, Handler: sqsjobs.SendReceiptHandler(pool)}
	if n, err := w.PollOnce(ctx); err != nil || n != 1 {
		t.Fatalf("1件受け取るはず: n=%d err=%v", n, err)
	}
	time.Sleep(1500 * time.Millisecond)
	if got := receiveAll(t, c, url); len(got) != 0 {
		t.Fatalf("消えているはず: %v", got)
	}
}

// River 6 と比べる: SQS で「後回し」にするには、見えない時間（可視性タイムアウト）を延ばす。
// ただし River の JobSnooze と違い、受け取った回数は増える。DLQ の回数を数え直すわけではない。
func TestSnooze_ChangeVisibilityStillCountsReceive(t *testing.T) {
	c := sqsClient(t)
	ctx := t.Context()
	url := newQueue(t, c, nil)
	if err := sqsjobs.SendReceipt(ctx, c, url, 1); err != nil {
		t.Fatal(err)
	}

	var counts []int
	for len(counts) < 3 {
		out, err := c.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl: aws.String(url), WaitTimeSeconds: 2,
			MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameApproximateReceiveCount},
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range out.Messages {
			var n int
			fmt.Sscan(m.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)], &n)
			counts = append(counts, n)
			// 在庫がまだ無いので、1秒後にもう一度見えるようにする（＝後回し）。
			if _, err := c.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
				QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle, VisibilityTimeout: 1,
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if fmt.Sprint(counts) != "[1 2 3]" {
		t.Fatalf("後回しにするたびに、受け取った回数が増える: %v", counts)
	}
}

// River 8 と比べる: 標準キューは同じ中身を2回送ると2件入る。
// FIFO キューは重複排除IDが同じなら、5分間は1件にまとめる。
func TestUnique_StandardVersusFIFO(t *testing.T) {
	c := sqsClient(t)
	ctx := t.Context()

	std := newQueue(t, c, nil)
	for range 2 {
		if err := sqsjobs.SendReceipt(ctx, c, std, 1); err != nil {
			t.Fatal(err)
		}
	}
	if got := receiveAll(t, c, std); len(got) != 2 {
		t.Fatalf("標準キューには2件入る: %v", got)
	}

	fifo := newQueue(t, c, map[string]string{"FifoQueue": "true"})
	for range 2 {
		if _, err := c.SendMessage(ctx, &sqs.SendMessageInput{
			QueueUrl: aws.String(fifo), MessageBody: aws.String(`{"order_id":1}`),
			MessageGroupId: aws.String("orders"), MessageDeduplicationId: aws.String("receipt-1"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got := receiveAll(t, c, fifo); len(got) != 1 {
		t.Fatalf("FIFO キューは1件にまとまる: %v", got)
	}
}

// River 9 と比べる: 遅らせて届けられるのは最大15分（900秒）まで。
func TestDelay_UpTo15Minutes(t *testing.T) {
	c := sqsClient(t)
	ctx := t.Context()
	url := newQueue(t, c, nil)

	if _, err := c.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(url), MessageBody: aws.String(`{"order_id":1}`), DelaySeconds: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if got := receiveAll(t, c, url); len(got) != 0 {
		t.Fatalf("2秒たつまでは届かない: %v", got)
	}
	time.Sleep(2 * time.Second)
	if got := receiveAll(t, c, url); len(got) != 1 {
		t.Fatalf("2秒たったら届く: %v", got)
	}

	_, err := c.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(url), MessageBody: aws.String(`{"order_id":1}`), DelaySeconds: 901,
	})
	if err == nil || !strings.Contains(err.Error(), "DelaySeconds") {
		t.Fatalf("901秒は断られるはず: %v", err)
	}
}
