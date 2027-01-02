// Package worker connects the CLI adapters to the factory for one invocation.
package worker

import (
	"context"
	"time"
)

type key struct{}

type Launch struct {
	Started   func(time.Time)
	Ambiguous []string
}

func Prepare(ctx context.Context) (context.Context, *Launch) {
	l := new(Launch)
	return context.WithValue(ctx, key{}, l), l
}

// Take keeps nested factory calls independent of the enclosing adapter.
func Take(ctx context.Context) (context.Context, *Launch) {
	l, _ := ctx.Value(key{}).(*Launch)
	if l != nil {
		ctx = context.WithValue(ctx, key{}, (*Launch)(nil))
	}
	return ctx, l
}
