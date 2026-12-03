package activity

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	test "go.temporal.io/server/common/testing"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newTestStartRequestValidator(t *testing.T, enabled bool) startRequestValidator {
	return startRequestValidator{
		config: &Config{
			Enabled:                       func(string) bool { return true },
			EnableInternalNexusOperations: func(string) bool { return enabled },
			BlobSizeLimitError:            defaultBlobSizeLimitError,
			BlobSizeLimitWarn:             defaultBlobSizeLimitWarn,
			MaxIDLengthLimit:              func() int { return defaultMaxIDLengthLimit },
			MaxUserMetadataDetailsSize:    defaultMaxUserMetadataDetailsSize,
			MaxUserMetadataSummarySize:    defaultMaxUserMetadataSummarySize,
			DefaultActivityRetryPolicy:    getDefaultRetrySettings,
			StartDelayEnabled:             func(string) bool { return true },
			EnableEagerStart:              func(string) bool { return false },
		},
		logger:        log.NewNoopLogger(),
		linkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
	}
}

func newTestInternalStartRequest() *activitypb.StartActivityExecutionRequest {
	return &activitypb.StartActivityExecutionRequest{
		FrontendRequest: &workflowservice.StartActivityExecutionRequest{
			ActivityId:          defaultActivityID,
			ActivityType:        &commonpb.ActivityType{Name: defaultActivityType},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: defaultTaskQueue},
			StartToCloseTimeout: durationpb.New(10 * time.Second),
		},
		ScheduledById:      "schedule-id",
		ScheduledStartTime: timestamppb.New(time.Unix(1000, 0)),
	}
}

func newTestProcessorContext() chasm.NexusOperationProcessorContext {
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: "ns-id", Name: defaultNamespaceID}, nil, "active")
	return chasm.NexusOperationProcessorContext{Namespace: ns, RequestID: "operation-request-id"}
}

func TestStartActivityExecutionProcessor(t *testing.T) {
	processorCtx := newTestProcessorContext()

	t.Run("normalizes and routes by activity ID", func(t *testing.T) {
		req := newTestInternalStartRequest()
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		res, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
		require.Equal(t, "ns-id", req.GetNamespaceId())
		require.Equal(t, defaultNamespaceID, req.GetFrontendRequest().GetNamespace())
		require.Equal(t, "operation-request-id", req.GetFrontendRequest().GetRequestId())
		// Normalization is applied to the request, which is re-serialized as the operation input.
		require.NotNil(t, req.GetFrontendRequest().GetRetryPolicy())
		// Server-only fields pass through.
		require.Equal(t, "schedule-id", req.GetScheduledById())
	})

	t.Run("accepts its own request ID when reprocessed on retry", func(t *testing.T) {
		req := newTestInternalStartRequest()
		req.FrontendRequest.RequestId = "operation-request-id"
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
	})

	for _, tc := range []struct {
		name    string
		mutate  func(*activitypb.StartActivityExecutionRequest)
		enabled bool
		wantErr string
	}{
		{name: "disabled", enabled: false, wantErr: "internal ActivityService Nexus operations are disabled"},
		{
			name:    "empty request",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest = nil },
			wantErr: "Request is empty",
		},
		{
			name:    "namespace ID mismatch",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.NamespaceId = "other" },
			wantErr: "does not match namespace ID in context",
		},
		{
			name:    "namespace mismatch",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.Namespace = "other" },
			wantErr: "does not match namespace in context",
		},
		{
			name:    "request ID set",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.RequestId = "caller-request-id" },
			wantErr: "RequestID should not be set",
		},
		{
			name:    "completion callbacks set",
			enabled: true,
			mutate: func(r *activitypb.StartActivityExecutionRequest) {
				r.FrontendRequest.CompletionCallbacks = []*commonpb.Callback{{}}
			},
			wantErr: "CompletionCallbacks should not be set",
		},
		{
			name:    "invalid activity",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.ActivityType = nil },
			wantErr: "activityType is not set",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := newTestInternalStartRequest()
			if tc.mutate != nil {
				tc.mutate(req)
			}
			processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, tc.enabled)}
			_, err := processor.ProcessInput(processorCtx, req)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestRequestCancelActivityExecutionProcessor(t *testing.T) {
	processorCtx := newTestProcessorContext()
	newRequest := func() *activitypb.RequestCancelActivityExecutionRequest {
		return &activitypb.RequestCancelActivityExecutionRequest{
			FrontendRequest: &workflowservice.RequestCancelActivityExecutionRequest{
				ActivityId: defaultActivityID,
				RunId:      uuid.NewString(),
				Reason:     "canceled by schedule overlap policy",
			},
		}
	}

	t.Run("routes by activity ID", func(t *testing.T) {
		req := newRequest()
		processor := requestCancelActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		res, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
		require.Equal(t, "ns-id", req.GetNamespaceId())
		require.Equal(t, defaultNamespaceID, req.GetFrontendRequest().GetNamespace())
		require.Equal(t, "operation-request-id", req.GetFrontendRequest().GetRequestId())
	})

	for _, tc := range []struct {
		name    string
		mutate  func(*activitypb.RequestCancelActivityExecutionRequest)
		enabled bool
		wantErr string
	}{
		{name: "disabled", enabled: false, wantErr: "internal ActivityService Nexus operations are disabled"},
		{
			name:    "namespace ID mismatch",
			enabled: true,
			mutate:  func(r *activitypb.RequestCancelActivityExecutionRequest) { r.NamespaceId = "other" },
			wantErr: "does not match namespace ID in context",
		},
		{
			name:    "request ID set",
			enabled: true,
			mutate: func(r *activitypb.RequestCancelActivityExecutionRequest) {
				r.FrontendRequest.RequestId = "caller-request-id"
			},
			wantErr: "RequestID should not be set",
		},
		{
			name:    "invalid run ID",
			enabled: true,
			mutate:  func(r *activitypb.RequestCancelActivityExecutionRequest) { r.FrontendRequest.RunId = "not-a-uuid" },
			wantErr: "invalid run id",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := newRequest()
			if tc.mutate != nil {
				tc.mutate(req)
			}
			processor := requestCancelActivityExecutionProcessor{validator: newTestStartRequestValidator(t, tc.enabled)}
			_, err := processor.ProcessInput(processorCtx, req)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestTerminateActivityExecutionProcessor(t *testing.T) {
	processorCtx := newTestProcessorContext()
	newRequest := func() *activitypb.TerminateActivityExecutionRequest {
		return &activitypb.TerminateActivityExecutionRequest{
			FrontendRequest: &workflowservice.TerminateActivityExecutionRequest{
				ActivityId: defaultActivityID,
				RunId:      uuid.NewString(),
				Reason:     "terminated by schedule overlap policy",
			},
		}
	}

	t.Run("routes by activity ID", func(t *testing.T) {
		req := newRequest()
		processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		res, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
		require.Equal(t, "ns-id", req.GetNamespaceId())
		require.Equal(t, defaultNamespaceID, req.GetFrontendRequest().GetNamespace())
		require.Equal(t, "operation-request-id", req.GetFrontendRequest().GetRequestId())
	})

	t.Run("disabled", func(t *testing.T) {
		processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, false)}
		_, err := processor.ProcessInput(processorCtx, newRequest())
		require.ErrorIs(t, err, ErrInternalNexusOperationsDisabled)
	})

	t.Run("invalid run ID", func(t *testing.T) {
		req := newRequest()
		req.FrontendRequest.RunId = "not-a-uuid"
		processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(processorCtx, req)
		require.ErrorContains(t, err, "invalid run id")
	})
}

func TestInternalNexusServiceRejectsWorkflowCallers(t *testing.T) {
	endpoint := chasm.NewNexusEndpointProcessor()
	endpoint.MustRegisterServiceProcessor(newInternalNexusServiceProcessor(newTestStartRequestValidator(t, true)))
	for _, op := range []string{
		InternalNexusService.StartActivityExecution.Name(),
		InternalNexusService.RequestCancelActivityExecution.Name(),
		InternalNexusService.TerminateActivityExecution.Name(),
	} {
		require.ErrorContains(t, endpoint.CheckWorkflowCall(InternalNexusService.ServiceName, op), "can't be called from a workflow")
	}
}
