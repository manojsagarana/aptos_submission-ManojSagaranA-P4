package ingest

import "testing"

func TestIdempotencyKeyReturnsOriginalEvent(t *testing.T) {
	store := NewStore()
	first, err := store.AppendWithIdempotency("tenant-a", "order-42", "order.paid", []byte(`{"ok":true}`), "event-1", "request-1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.AppendWithIdempotency("tenant-a", "order-42", "order.paid", []byte(`{"ok":true}`), "event-2", "request-1")
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != second.ID || first.Sequence != second.Sequence || store.Len() != 1 {
		t.Fatalf("first=%#v second=%#v len=%d", first, second, store.Len())
	}
}
