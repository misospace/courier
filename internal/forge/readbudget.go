package forge

import (
	"context"
	"errors"
	"sync/atomic"
)

// ErrReadTooLarge reports that a provider read stopped mid-read because the
// response bytes it accounted against the caller's read budget crossed the
// bound. The world was observed and the observation is simply too large: the
// same read outgrows the bound again, so the answer is definite and a caller
// must never retry it. The budget carries no transient-availability marker,
// so classification sees a verdict, not an unobserved world.
var ErrReadTooLarge = errors.New("forge: read outgrew the aggregate read bound")

// readBudget accumulates the response bytes of one logical read against the
// bound its caller set. A budget is created per read, so one read's pages
// account together and never against another's.
type readBudget struct {
	limit int64
	used  atomic.Int64
}

type readBudgetKey struct{}

// WithReadByteBudget returns a context bounding one logical forge read: a
// provider whose read fans out into paginated responses accounts every
// response body it reads against the budget with ConsumeReadBytes and stops
// with ErrReadTooLarge once the sum crosses maxBytes, instead of materializing
// the whole listing. Callers that must hold the materialized value inside
// their own response bound install one explicitly. A provider whose
// operator-side walk materializes a listing installs a default with
// WithDefaultReadByteBudget, which never replaces an explicit caller budget.
// A maxBytes of zero or less installs no budget.
func WithReadByteBudget(ctx context.Context, maxBytes int64) context.Context {
	if maxBytes <= 0 {
		return ctx
	}
	return context.WithValue(ctx, readBudgetKey{}, &readBudget{limit: maxBytes})
}

// WithDefaultReadByteBudget returns ctx with a maxBytes read budget only when
// ctx carries none, so a provider default never replaces a caller's own bound.
// A maxBytes of zero or less changes nothing.
func WithDefaultReadByteBudget(ctx context.Context, maxBytes int64) context.Context {
	if maxBytes <= 0 {
		return ctx
	}
	if budget, _ := ctx.Value(readBudgetKey{}).(*readBudget); budget != nil {
		return ctx
	}
	return WithReadByteBudget(ctx, maxBytes)
}

// ConsumeReadBytes accounts n response bytes against the read budget on ctx,
// if it carries one, and returns ErrReadTooLarge once the accounted sum
// crosses the bound. It returns nil when ctx carries no budget. The bytes of
// the body that crosses are accounted too, so a bounded read holds at most the
// bound plus one response, never the whole listing.
func ConsumeReadBytes(ctx context.Context, n int64) error {
	budget, _ := ctx.Value(readBudgetKey{}).(*readBudget)
	if budget == nil {
		return nil
	}
	if budget.used.Add(n) > budget.limit {
		return ErrReadTooLarge
	}
	return nil
}
