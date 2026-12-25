package forge

import (
	"context"
	"errors"
	"testing"
)

func TestConsumeReadBytesWithoutBudgetIsUnbounded(t *testing.T) {
	t.Parallel()
	if err := ConsumeReadBytes(context.Background(), 1<<40); err != nil {
		t.Fatalf("unbudgeted read failed: %v", err)
	}
}

func TestWithReadByteBudgetInstallsNothingWhenNotPositive(t *testing.T) {
	t.Parallel()
	for _, limit := range []int64{0, -1} {
		ctx := WithReadByteBudget(context.Background(), limit)
		if err := ConsumeReadBytes(ctx, 1<<40); err != nil {
			t.Fatalf("budget %d must install no bound: %v", limit, err)
		}
	}
}

func TestConsumeReadBytesCrossingTheBound(t *testing.T) {
	t.Parallel()
	ctx := WithReadByteBudget(context.Background(), 100)
	if err := ConsumeReadBytes(ctx, 99); err != nil {
		t.Fatalf("99 of 100 bytes failed: %v", err)
	}
	if err := ConsumeReadBytes(ctx, 1); err != nil {
		t.Fatalf("exactly 100 of 100 bytes failed: %v", err)
	}
	if err := ConsumeReadBytes(ctx, 1); !errors.Is(err, ErrReadTooLarge) {
		t.Fatalf("crossing error = %v, want ErrReadTooLarge", err)
	}
	if err := ConsumeReadBytes(ctx, 1); !errors.Is(err, ErrReadTooLarge) {
		t.Fatalf("a read after the crossing is still refused: %v", err)
	}
}

func TestWithDefaultReadByteBudgetInstallsWhenUnset(t *testing.T) {
	t.Parallel()
	ctx := WithDefaultReadByteBudget(context.Background(), 5)
	if err := ConsumeReadBytes(ctx, 5); err != nil {
		t.Fatalf("5 of 5 bytes failed: %v", err)
	}
	if err := ConsumeReadBytes(ctx, 1); !errors.Is(err, ErrReadTooLarge) {
		t.Fatalf("crossing error = %v, want ErrReadTooLarge", err)
	}
}

func TestWithDefaultReadByteBudgetPreservesCallerBudget(t *testing.T) {
	t.Parallel()
	ctx := WithDefaultReadByteBudget(WithReadByteBudget(context.Background(), 5), 100)
	if err := ConsumeReadBytes(ctx, 6); !errors.Is(err, ErrReadTooLarge) {
		t.Fatalf("default budget replaced the caller's tighter bound: %v", err)
	}
}

func TestReadBudgetsArePerRead(t *testing.T) {
	t.Parallel()
	first := WithReadByteBudget(context.Background(), 10)
	second := WithReadByteBudget(context.Background(), 10)
	if err := ConsumeReadBytes(first, 10); err != nil {
		t.Fatal(err)
	}
	if err := ConsumeReadBytes(second, 10); err != nil {
		t.Fatalf("the second read was bounded by the first: %v", err)
	}
}
