package nexus

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSystemStartInfo(t *testing.T) {
	ctx, info := WithSystemStartInfo(context.Background())
	require.False(t, info.Created)
	SetSystemStartCreated(ctx, true)
	require.True(t, info.Created)

	// Setting without collected start info is a no-op.
	SetSystemStartCreated(context.Background(), true)
}
