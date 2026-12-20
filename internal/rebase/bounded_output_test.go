package rebase

import "testing"

func TestCappedBufferDiscardsPastLimit(t *testing.T) {
	var b cappedBuffer
	b.limit = 8
	if _, err := b.Write([]byte("abcd")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Write([]byte("efghijkl")); err != nil {
		t.Fatal(err)
	}
	if !b.overflow {
		t.Fatal("overflow = false, want true past the limit")
	}
	if b.String() != "abcdefgh" {
		t.Fatalf("String = %q, want the retained prefix", b.String())
	}
	if len(b.Bytes()) != 8 {
		t.Fatalf("Bytes = %d bytes, want the cap", len(b.Bytes()))
	}
	if _, err := b.Write([]byte("more")); err != nil {
		t.Fatalf("Write past the limit: %v", err)
	}
	if b.String() != "abcdefgh" {
		t.Fatalf("String = %q, want the excess discarded", b.String())
	}
}
