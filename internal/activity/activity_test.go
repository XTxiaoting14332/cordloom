package activity

import (
	"testing"
	"time"
)

func TestTouchLastAndReset(t *testing.T) {
	ResetForTest()
	if !Last().IsZero() {
		t.Fatal("Last must be zero before any Touch")
	}

	base := time.Now()
	restore := SetNowFuncForTest(func() time.Time { return base })
	defer restore()

	Touch()
	if got := Last(); !got.Equal(base) {
		t.Fatalf("Last=%v want %v", got, base)
	}

	later := base.Add(time.Minute)
	restore2 := SetNowFuncForTest(func() time.Time { return later })
	defer restore2()
	Touch()
	if got := Last(); !got.Equal(later) {
		t.Fatalf("Last=%v want %v", got, later)
	}

	ResetForTest()
	if !Last().IsZero() {
		t.Fatal("ResetForTest must clear the timestamp")
	}
}
