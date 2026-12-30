package runtime

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"cordloom/internal/store"
)

// The cancellation-proof contract: ErrTurnStoppedByCancel is the strict
// verdict layered on top of context.Canceled. These tests pin the
// errors.Is matrix that every RunTurn implementation and every caller
// may rely on.

func TestErrTurnStoppedByCancelStaysInCanceledClass(t *testing.T) {
	if !errors.Is(ErrTurnStoppedByCancel, context.Canceled) {
		t.Fatal("proof must satisfy errors.Is(err, context.Canceled)")
	}
	if !errors.Is(ErrTurnStoppedByCancel, ErrTurnStoppedByCancel) {
		t.Fatal("proof must satisfy errors.Is(err, ErrTurnStoppedByCancel)")
	}
	if errors.Is(ErrTurnStoppedByCancel, context.DeadlineExceeded) {
		t.Fatal("proof must not satisfy errors.Is(err, context.DeadlineExceeded)")
	}
	if errors.Is(ErrTurnStoppedByCancel, ErrOutcomeUnknown) {
		t.Fatal("proof must not satisfy errors.Is(err, ErrOutcomeUnknown)")
	}
}

func TestErrTurnStoppedByCancelWrappedKeepsBothVerdicts(t *testing.T) {
	// Implementations attach run/session detail by wrapping the
	// sentinel; both the strict proof and the canceled class must
	// survive the wrap.
	err := fmt.Errorf("run_turn run-42 on node n1: %w", ErrTurnStoppedByCancel)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("wrapped proof lost the strict verdict: %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("wrapped proof lost context.Canceled: %v", err)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("wrapped proof gained foreign verdicts: %v", err)
	}
}

func TestErrTurnStoppedByCancelComposesWithCause(t *testing.T) {
	// The proof may be wrapped together with the underlying cause
	// (process exit, transport error, ...); all verdicts must hold.
	cause := errors.New("agent process exited")
	err := fmt.Errorf("%w: %w", ErrTurnStoppedByCancel, cause)
	if !errors.Is(err, ErrTurnStoppedByCancel) || !errors.Is(err, context.Canceled) || !errors.Is(err, cause) {
		t.Fatalf("composed proof = %v", err)
	}
}

func TestOrdinaryContextErrorsAreNotProof(t *testing.T) {
	// The strict verdict is opt-in: bare or wrapped context.Canceled —
	// the shape every ambiguous cancel currently produces — must never
	// satisfy ErrTurnStoppedByCancel.
	for _, err := range []error{
		context.Canceled,
		fmt.Errorf("wait for turn: %w", context.Canceled),
		fmt.Errorf("%w: session busy", context.Canceled),
	} {
		if errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("ordinary context error %v must not satisfy the proof", err)
		}
	}
}

func TestDeadlineAndOutcomeUnknownAreNotProof(t *testing.T) {
	for _, err := range []error{
		context.DeadlineExceeded,
		fmt.Errorf("turn deadline: %w", context.DeadlineExceeded),
		ErrOutcomeUnknown,
		fmt.Errorf("%w: node gone", ErrOutcomeUnknown),
	} {
		if errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("%v must not satisfy the proof", err)
		}
	}
	// DeadlineExceeded is not even in the canceled class.
	if errors.Is(fmt.Errorf("t: %w", context.DeadlineExceeded), context.Canceled) {
		t.Fatal("deadline must not satisfy context.Canceled")
	}
}

// cancelProofRuntime returns a fixed error from RunTurn to pin that the
// proof travels through the unchanged Runtime interface as an ordinary
// error value — no signature or interface change is involved.
type cancelProofRuntime struct{ err error }

func (r cancelProofRuntime) EnsureSession(context.Context, store.Agent, store.Thread, string) (string, error) {
	return "sid", nil
}

func (r cancelProofRuntime) RunTurn(context.Context, string, string, func(Event)) (string, error) {
	return "", r.err
}

func (r cancelProofRuntime) Cancel(string) error { return nil }

func TestRunTurnReturnsCancelProofUnchanged(t *testing.T) {
	var rt Runtime = cancelProofRuntime{
		err: fmt.Errorf("agent process exited on cancel: %w", ErrTurnStoppedByCancel),
	}
	_, err := rt.RunTurn(context.Background(), "sid", "prompt", nil)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("RunTurn lost the strict proof: %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunTurn lost context.Canceled: %v", err)
	}
}
