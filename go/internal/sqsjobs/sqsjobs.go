// Package sqsjobs は、River で作った「領収書メールのジョブ」を Amazon SQS で作り直したものです。
//
// River ではジョブが PostgreSQL の行でしたが、SQS ではジョブがキューのメッセージになります。
// メッセージの中身は River のジョブと同じ JSON（{"order_id": 1}）にそろえているので、
// Python から送ったメッセージもこのワーカーで処理できます。
//
// AWS の代わりに、手元で動く AWS Emulator を相手にテストします（sqsjobs_test.go）。
package sqsjobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kinatsugu/river-go-python/go/internal/jobs"
)

// ReceiptQueueName は領収書のメッセージを置くキューの名前です。Python 側と同じ名前にします。
const ReceiptQueueName = "send-receipt"

// EnsureQueue はキューを作り（あれば何もしない）、URL を返します。
func EnsureQueue(ctx context.Context, c *sqs.Client, name string, attrs map[string]string) (string, error) {
	out, err := c.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(name), Attributes: attrs})
	if err != nil {
		return "", err
	}
	return *out.QueueUrl, nil
}

// SendReceipt は領収書のメッセージを1件送ります。
func SendReceipt(ctx context.Context, c *sqs.Client, queueURL string, orderID int64) error {
	body, err := json.Marshal(jobs.SendReceiptArgs{OrderID: orderID})
	if err != nil {
		return err
	}
	_, err = c.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(queueURL), MessageBody: aws.String(string(body))})
	return err
}

// Message はハンドラーに渡す1件分のメッセージです。
type Message struct {
	Body string
	// ReceiveCount は、このメッセージが何回受け取られたか（1から数える）。River の Attempt に当たる。
	ReceiveCount int
}

// ErrDrop を返すと、リトライせずにメッセージを消します。River の JobCancel に当たります。
var ErrDrop = errors.New("drop message")

// Handler は1件のメッセージを処理します。
// nil を返すとメッセージを消し、ErrDrop 以外のエラーを返すとメッセージを残します。
// 残したメッセージは、可視性タイムアウトのあとで、もう一度届きます（＝リトライ）。
type Handler func(ctx context.Context, m Message) error

// Worker はキューを見張って、届いたメッセージをハンドラーに渡します。
type Worker struct {
	Client   *sqs.Client
	QueueURL string
	Handler  Handler
	// WaitSeconds はロングポーリングで待つ秒数です（0なら1秒）。
	WaitSeconds int32
}

// PollOnce はメッセージを1回取りに行き、処理した件数を返します。
func (w *Worker) PollOnce(ctx context.Context) (int, error) {
	wait := w.WaitSeconds
	if wait == 0 {
		wait = 1
	}
	out, err := w.Client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:                    aws.String(w.QueueURL),
		MaxNumberOfMessages:         10,
		WaitTimeSeconds:             wait,
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameApproximateReceiveCount},
	})
	if err != nil {
		return 0, err
	}
	for _, m := range out.Messages {
		n, _ := strconv.Atoi(m.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)])
		err := w.Handler(ctx, Message{Body: aws.ToString(m.Body), ReceiveCount: n})
		if err != nil && !errors.Is(err, ErrDrop) {
			continue // 消さない。もう一度届くのを待つ。
		}
		if _, err := w.Client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
			QueueUrl: aws.String(w.QueueURL), ReceiptHandle: m.ReceiptHandle,
		}); err != nil {
			return 0, err
		}
	}
	return len(out.Messages), nil
}

// SendReceiptHandler は orders.receipt_sent を true にします。
// River 版（jobs.SendReceiptWorker）と違い、DB の更新とメッセージの削除は1つのトランザクションにできません。
// 更新のあと削除の前に落ちると、同じメッセージがもう一度届きます。
// そのため「すでに true なら何もしない」ように書いて、2回処理しても困らないようにします。
func SendReceiptHandler(pool *pgxpool.Pool) Handler {
	return func(ctx context.Context, m Message) error {
		var args jobs.SendReceiptArgs
		if err := json.Unmarshal([]byte(m.Body), &args); err != nil {
			return fmt.Errorf("%w: 中身を読めません: %v", ErrDrop, err)
		}
		tag, err := pool.Exec(ctx, `UPDATE orders SET receipt_sent = true WHERE id = $1`, args.OrderID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			// 注文が無いなら何度やり直しても無駄なので、リトライせずに消す。
			return fmt.Errorf("%w: order %d not found", ErrDrop, args.OrderID)
		}
		return nil
	}
}
