package nexus

import "context"

type systemStartInfoKey struct{}

// SystemStartInfo carries information about the start of a system Nexus operation that its Nexus result doesn't
// express, such as whether an asynchronous start created a new execution or returned an existing one.
type SystemStartInfo struct {
	// Created is true if the operation's handler reported that it created a new execution.
	Created bool
}

// WithSystemStartInfo returns a context that collects the start info of a system Nexus operation, and the info
// that operation handlers update through it.
func WithSystemStartInfo(ctx context.Context) (context.Context, *SystemStartInfo) {
	info := &SystemStartInfo{}
	return context.WithValue(ctx, systemStartInfoKey{}, info), info
}

// SetSystemStartCreated records whether a system Nexus operation's start created a new execution. It's a no-op if
// the context doesn't collect start info. See [WithSystemStartInfo].
func SetSystemStartCreated(ctx context.Context, created bool) {
	if info, ok := ctx.Value(systemStartInfoKey{}).(*SystemStartInfo); ok {
		info.Created = created
	}
}
