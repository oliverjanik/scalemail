package emailq

import (
	"bytes"
	"os"
	"testing"

	"github.com/boltdb/bolt"
)

const (
	testDb = "test.db"
)

var (
	q *EmailQ
)

func TestMain(m *testing.M) {
	queue, err := New(testDb)
	if err != nil {
		panic(err)
	}

	q = queue
	r := m.Run()

	q.Close()
	err = os.Remove(testDb)
	if err != nil {
		panic(err)
	}

	os.Exit(r)
}

func TestNormalFlow(t *testing.T) {
	err := q.Push(createMsg())
	if err != nil {
		t.Fatal("Error pushing:", err)
	}

	key, _, err := q.Pop()
	if err != nil || key == nil {
		t.Fatal("Error popping:", err)
	}

	err = q.Settle(key, nil, nil)
	if err != nil {
		t.Fatal("Error removing delivered:", err)
	}
}

func TestRetryFlow(t *testing.T) {
	err := q.Push(createMsg())

	key, _, err := q.Pop()
	if err != nil || key == nil {
		t.Fatal("Error popping:", err)
	}

	err = q.Settle(key, []string{"a", "b"}, nil)
	if err != nil {
		t.Fatal("Error pushing retry:", err)
	}

	key, _, err = q.Pop()
	if key != nil {
		t.Fatal("Retry needs to wait")
	}
}

// A partly delivered message: "a" got it, "b" was deferred and "c" rejected. "b" is retried at once,
// with no retry counted, since the attempt made progress.
func TestSettleSplitsRecipients(t *testing.T) {
	m := createMsg()
	m.To = []string{"a", "b", "c"}
	q.Push(m)

	key, _, err := q.Pop()
	if err != nil || key == nil {
		t.Fatal("Error popping:", err)
	}

	if err := q.Settle(key, []string{"b"}, []string{"c"}); err != nil {
		t.Fatal("Error settling:", err)
	}

	retryKey, retry, err := q.Pop()
	if err != nil || retryKey == nil || len(retry.To) != 1 || retry.To[0] != "b" || retry.Retry != 0 {
		t.Fatalf("retry popped as %v, want [b] due now with retry 0 (err %v)", retry, err)
	}
	q.Settle(retryKey, nil, nil)

	q.db.View(func(tx *bolt.Tx) error {
		if dead := decode(tx.Bucket(deadBucket).Get(key)); len(dead.To) != 1 || dead.To[0] != "c" {
			t.Errorf("dead letter holds %v, want [c]", dead.To)
		}

		if tx.Bucket(outgoingBucket).Get(key) != nil {
			t.Error("message is still in outgoing")
		}

		return nil
	})
}

func TestCrashFlow(t *testing.T) {
	err := q.Push(createMsg())

	k1, msg1, err := q.Pop()
	if err != nil || k1 == nil {
		t.Fatal("Error popping:", err)
	}

	err = q.Recover()
	if err != nil {
		t.Fatal("Error recovering:", err)
	}

	k2, msg2, err := q.Pop()
	if err != nil {
		t.Fatal("Error popping:", err)
	}

	if bytes.Equal(k1, k2) {
		t.Fatal("Message should get a new key", string(k1), string(k2))
	}

	if msg1.From != msg2.From {
		t.Fatal("Outgoing message does not match", string(k1), string(k2))
	}

	err = q.Settle(k2, nil, nil)
	if err != nil {
		t.Fatal("Error removing delivered:", err)
	}
}

func createMsg() *Msg {
	return &Msg{
		Host: "host",
		From: "from",
		To:   []string{"a", "b"},
		Data: nil,
	}
}
