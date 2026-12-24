package budget

import "testing"

func TestReserve(t *testing.T) {
	b := New(100)
	first, ok := b.Reserve(60)
	if !ok {
		t.Fatal("60 of 100 bytes refused")
	}
	if _, ok := b.Reserve(41); ok {
		t.Fatal("101 of 100 bytes accepted")
	}
	// The refused request must leave nothing behind.
	second, ok := b.Reserve(40)
	if !ok || b.Used() != 100 {
		t.Fatalf("40 bytes that fit: ok %v, used %d", ok, b.Used())
	}
	first()
	second()
	if b.Used() != 0 {
		t.Fatalf("%d bytes used after every release", b.Used())
	}
}

func TestNoLimit(t *testing.T) {
	release, ok := New(0).Reserve(1 << 40)
	if !ok {
		t.Fatal("refused without a limit")
	}
	release()
}
