package signing

import (
	"strings"
	"testing"
)

func TestRotationEmitsBothSignatures(t *testing.T) {
	signer, err := New(Key{ID: "v1", Secret: []byte("old")}, Key{ID: "v2", Secret: []byte("new")})
	if err != nil {
		t.Fatal(err)
	}
	header := signer.Header([]byte(`{"delivery_id":"del-1","sequence":1}`))
	if !strings.HasPrefix(header, "v1=") || !strings.Contains(header, ", v2=") {
		t.Fatalf("rotation header = %q", header)
	}
}
