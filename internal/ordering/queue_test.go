package ordering

import (
	"testing"
	"time"
)

func TestQueueBlocksOnlyTheFailedKey(t *testing.T) {
	q := NewQueue()
	for _, item := range []Item{
		{Key: "order-42", Sequence: 1, ID: "paid"},
		{Key: "order-42", Sequence: 2, ID: "shipped"},
		{Key: "order-43", Sequence: 1, ID: "paid-43"},
	} {
		if err := q.Enqueue(item); err != nil {
			t.Fatal(err)
		}
	}

	claimed, err := q.Claim("order-42", 1, time.Now())
	if err != nil || claimed.ID != "paid" {
		t.Fatalf("claim = %#v, %v", claimed, err)
	}
	if _, err := q.Claim("order-42", 2, time.Now()); err != ErrKeyInFlight {
		t.Fatalf("second same-key claim error = %v, want %v", err, ErrKeyInFlight)
	}
	if _, err := q.Claim("order-43", 1, time.Now()); err != nil {
		t.Fatalf("unrelated key was blocked: %v", err)
	}
	if err := q.Block("order-42", time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	ready := q.Ready(time.Now())
	if len(ready) != 0 {
		t.Fatalf("blocked key was ready: %#v", ready)
	}
}

func TestQueueReleasesNextSequenceOnlyAfterComplete(t *testing.T) {
	q := NewQueue()
	_ = q.Enqueue(Item{Key: "order-42", Sequence: 1, ID: "paid"})
	_ = q.Enqueue(Item{Key: "order-42", Sequence: 2, ID: "shipped"})
	if _, err := q.Claim("order-42", 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := q.Complete("order-42", 1); err != nil {
		t.Fatal(err)
	}
	ready := q.Ready(time.Now())
	if len(ready) != 1 || ready[0].Sequence != 2 {
		t.Fatalf("ready after complete = %#v", ready)
	}
}
