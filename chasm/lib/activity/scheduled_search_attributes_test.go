package activity

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"google.golang.org/grpc/metadata"
)

func scheduledStartRequest(t *testing.T, startTime time.Time, extra map[string]*commonpb.Payload) *workflowservice.StartActivityExecutionRequest {
	id, err := sadefs.EncodeValue("schedule-id", enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	require.NoError(t, err)
	ts, err := sadefs.EncodeValue(startTime, enumspb.INDEXED_VALUE_TYPE_DATETIME)
	require.NoError(t, err)
	fields := map[string]*commonpb.Payload{
		sadefs.TemporalScheduledById:      id,
		sadefs.TemporalScheduledStartTime: ts,
	}
	for k, v := range extra {
		fields[k] = v
	}
	return &workflowservice.StartActivityExecutionRequest{
		SearchAttributes: &commonpb.SearchAttributes{IndexedFields: fields},
	}
}

func contextWithPrincipal(principalType, principalName string) context.Context {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.MD{})
	return headers.SetPrincipal(ctx, &commonpb.Principal{Type: principalType, Name: principalName})
}

func TestTakeScheduledSearchAttributes(t *testing.T) {
	startTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	custom, err := sadefs.EncodeValue("value", enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	require.NoError(t, err)

	t.Run("internal principal", func(t *testing.T) {
		req := scheduledStartRequest(t, startTime, map[string]*commonpb.Payload{"CustomKeywordField": custom})
		ctx := contextWithPrincipal(authorization.InternalPrincipalType, authorization.InternalPrincipalName)

		id, ts, err := takeScheduledSearchAttributes(ctx, req)
		require.NoError(t, err)
		require.Equal(t, "schedule-id", id)
		require.True(t, startTime.Equal(ts.AsTime()))
		require.Equal(t, map[string]*commonpb.Payload{"CustomKeywordField": custom}, req.GetSearchAttributes().GetIndexedFields())
	})

	t.Run("no principal", func(t *testing.T) {
		// Without an authorizer, no principal is propagated; the attributes are accepted, as for time skipping.
		req := scheduledStartRequest(t, startTime, nil)

		id, _, err := takeScheduledSearchAttributes(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, "schedule-id", id)
		require.Empty(t, req.GetSearchAttributes().GetIndexedFields())
	})

	t.Run("external principal", func(t *testing.T) {
		req := scheduledStartRequest(t, startTime, nil)
		ctx := contextWithPrincipal("jwt", "user")

		id, ts, err := takeScheduledSearchAttributes(ctx, req)
		require.NoError(t, err)
		require.Empty(t, id)
		require.Nil(t, ts)
		// Left in place, so the start is rejected for using reserved search attributes.
		require.Len(t, req.GetSearchAttributes().GetIndexedFields(), 2)
	})

	t.Run("not scheduled", func(t *testing.T) {
		req := &workflowservice.StartActivityExecutionRequest{
			SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"CustomKeywordField": custom}},
		}

		id, ts, err := takeScheduledSearchAttributes(context.Background(), req)
		require.NoError(t, err)
		require.Empty(t, id)
		require.Nil(t, ts)
		require.Len(t, req.GetSearchAttributes().GetIndexedFields(), 1)
	})

	t.Run("only one attribute", func(t *testing.T) {
		req := scheduledStartRequest(t, startTime, nil)
		delete(req.SearchAttributes.IndexedFields, sadefs.TemporalScheduledStartTime)

		_, _, err := takeScheduledSearchAttributes(context.Background(), req)
		var invalidArgument *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgument)
	})
}
