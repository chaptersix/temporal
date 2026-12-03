package activity

import (
	"context"

	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/protobuf/proto"
)

// InternalNexusService references the operations of the activity library's internal ActivityService on the
// __temporal_system Nexus endpoint. It is named after, and uses the request types of, the library's internal gRPC
// ActivityService, which carry server-only fields such as the schedule that started an activity. Only server
// components can call its operations, e.g. the scheduler starting, canceling and terminating scheduled activities.
var InternalNexusService = struct {
	ServiceName                    string
	StartActivityExecution         nexus.OperationReference[*activitypb.StartActivityExecutionRequest, *activitypb.StartActivityExecutionResponse]
	RequestCancelActivityExecution nexus.OperationReference[*activitypb.RequestCancelActivityExecutionRequest, *activitypb.RequestCancelActivityExecutionResponse]
	TerminateActivityExecution     nexus.OperationReference[*activitypb.TerminateActivityExecutionRequest, *activitypb.TerminateActivityExecutionResponse]
}{
	ServiceName:                    activitypb.ActivityService_ServiceDesc.ServiceName,
	StartActivityExecution:         nexus.NewOperationReference[*activitypb.StartActivityExecutionRequest, *activitypb.StartActivityExecutionResponse]("StartActivityExecution"),
	RequestCancelActivityExecution: nexus.NewOperationReference[*activitypb.RequestCancelActivityExecutionRequest, *activitypb.RequestCancelActivityExecutionResponse]("RequestCancelActivityExecution"),
	TerminateActivityExecution:     nexus.NewOperationReference[*activitypb.TerminateActivityExecutionRequest, *activitypb.TerminateActivityExecutionResponse]("TerminateActivityExecution"),
}

var ErrInternalNexusOperationsDisabled = serviceerror.NewUnimplemented("internal ActivityService Nexus operations are disabled")

// startActivityExecutionOperation starts a standalone activity. It runs on the history shard that owns the activity.
// It starts asynchronously once the activity execution is created, and completes via the caller's callback, which is
// attached to the activity as a completion callback, so its outcome is the activity's Nexus completion. The operation
// itself can't be canceled; callers cancel the activity with the RequestCancelActivityExecution operation.
type startActivityExecutionOperation struct {
	nexus.UnimplementedOperation[*activitypb.StartActivityExecutionRequest, *activitypb.StartActivityExecutionResponse]

	handler *handler
}

func (o *startActivityExecutionOperation) Name() string {
	return InternalNexusService.StartActivityExecution.Name()
}

func (o *startActivityExecutionOperation) Start(
	ctx context.Context,
	req *activitypb.StartActivityExecutionRequest,
	options nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[*activitypb.StartActivityExecutionResponse], error) {
	// The processor validated and normalized the request, and set its request ID to the operation's.
	req = proto.CloneOf(req)
	frontendReq := req.GetFrontendRequest()
	if !o.handler.config.EnableInternalNexusOperations(frontendReq.GetNamespace()) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	if options.CallbackURL != "" {
		frontendReq.CompletionCallbacks = []*commonpb.Callback{{
			Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{Url: options.CallbackURL, Header: options.CallbackHeader},
			},
		}}
	}
	resp, err := o.handler.StartActivityExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	// A retried start with the same request ID returns the existing activity; report which happened.
	commonnexus.SetSystemStartCreated(ctx, resp.GetFrontendResponse().GetStarted())
	runID := resp.GetFrontendResponse().GetRunId()
	nexus.AddHandlerLinks(ctx, commonnexus.ConvertLinkActivityToNexusLink(&commonpb.Link_Activity{
		Namespace:  frontendReq.GetNamespace(),
		ActivityId: frontendReq.GetActivityId(),
		RunId:      runID,
	}))

	// The token only identifies the operation; it's never used to address the activity. Callers find the run ID in
	// the activity link.
	return &nexus.HandlerStartOperationResultAsync{OperationToken: runID}, nil
}

// requestCancelActivityExecutionOperation synchronously requests cancellation of a standalone activity run. The
// activity closes once its worker acknowledges the cancellation.
type requestCancelActivityExecutionOperation struct {
	nexus.UnimplementedOperation[*activitypb.RequestCancelActivityExecutionRequest, *activitypb.RequestCancelActivityExecutionResponse]

	handler *handler
}

func (o *requestCancelActivityExecutionOperation) Name() string {
	return InternalNexusService.RequestCancelActivityExecution.Name()
}

func (o *requestCancelActivityExecutionOperation) Start(
	ctx context.Context,
	req *activitypb.RequestCancelActivityExecutionRequest,
	_ nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[*activitypb.RequestCancelActivityExecutionResponse], error) {
	if !o.handler.config.EnableInternalNexusOperations(req.GetFrontendRequest().GetNamespace()) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	resp, err := o.handler.RequestCancelActivityExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nexus.HandlerStartOperationResultSync[*activitypb.RequestCancelActivityExecutionResponse]{Value: resp}, nil
}

// terminateActivityExecutionOperation synchronously terminates a standalone activity run.
type terminateActivityExecutionOperation struct {
	nexus.UnimplementedOperation[*activitypb.TerminateActivityExecutionRequest, *activitypb.TerminateActivityExecutionResponse]

	handler *handler
}

func (o *terminateActivityExecutionOperation) Name() string {
	return InternalNexusService.TerminateActivityExecution.Name()
}

func (o *terminateActivityExecutionOperation) Start(
	ctx context.Context,
	req *activitypb.TerminateActivityExecutionRequest,
	_ nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[*activitypb.TerminateActivityExecutionResponse], error) {
	if !o.handler.config.EnableInternalNexusOperations(req.GetFrontendRequest().GetNamespace()) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	resp, err := o.handler.TerminateActivityExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nexus.HandlerStartOperationResultSync[*activitypb.TerminateActivityExecutionResponse]{Value: resp}, nil
}

// validateInternalRequest checks that an internal request targets the caller's namespace, and fills in the namespace
// fields if they're unset.
func validateInternalRequest(ctx chasm.NexusOperationProcessorContext, namespaceID *string, namespaceName *string) error {
	nsID, nsName := ctx.Namespace.ID().String(), ctx.Namespace.Name().String()
	if *namespaceID == "" {
		*namespaceID = nsID
	} else if *namespaceID != nsID {
		return serviceerror.NewInvalidArgumentf("namespace ID in request %q does not match namespace ID in context %q", *namespaceID, nsID)
	}
	if *namespaceName == "" {
		*namespaceName = nsName
	} else if *namespaceName != nsName {
		return serviceerror.NewInvalidArgumentf("namespace in request %q does not match namespace in context %q", *namespaceName, nsName)
	}
	return nil
}

// startActivityExecutionProcessor validates and normalizes StartActivityExecution input on the caller's history host,
// with the same validation as WorkflowService.StartActivityExecution, and routes the operation to the shard that owns
// the activity.
type startActivityExecutionProcessor struct {
	validator startRequestValidator
}

func (p startActivityExecutionProcessor) ProcessInput(
	ctx chasm.NexusOperationProcessorContext,
	req *activitypb.StartActivityExecutionRequest,
) (*chasm.NexusOperationProcessorResult, error) {
	if req.GetFrontendRequest() == nil {
		return nil, serviceerror.NewInvalidArgument("Request is empty")
	}
	nsName := ctx.Namespace.Name().String()
	if !p.validator.config.Enabled(nsName) {
		return nil, ErrStandaloneActivityDisabled
	}
	if !p.validator.config.EnableInternalNexusOperations(nsName) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	frontendReq := req.GetFrontendRequest()
	if err := validateInternalRequest(ctx, &req.NamespaceId, &frontendReq.Namespace); err != nil {
		return nil, err
	}
	// Retried invocations re-process the stored input, which carries the operation's request ID.
	if frontendReq.GetRequestId() != "" && frontendReq.GetRequestId() != ctx.RequestID {
		return nil, serviceerror.NewInvalidArgument("RequestID should not be set on the request")
	}
	frontendReq.RequestId = ctx.RequestID
	if len(frontendReq.GetCompletionCallbacks()) > 0 {
		return nil, serviceerror.NewInvalidArgument("CompletionCallbacks should not be set on the request")
	}
	if frontendReq.GetOnConflictOptions() != nil {
		return nil, serviceerror.NewInvalidArgument("OnConflictOptions should not be set on the request")
	}

	// No callbacks are validated here (they're rejected above), so validation doesn't need a request context.
	validated, err := p.validator.validateAndPopulate(context.Background(), frontendReq)
	if err != nil {
		return nil, err
	}
	// validateAndPopulate returns a clone. Copy the normalized request back, so it's the one re-serialized.
	req.FrontendRequest = validated

	return &chasm.NexusOperationProcessorResult{
		RoutingKey: chasm.NexusOperationRoutingKeyExecution{
			NamespaceID: req.GetNamespaceId(),
			BusinessID:  validated.GetActivityId(),
		},
	}, nil
}

// requestCancelActivityExecutionProcessor validates RequestCancelActivityExecution input, with the same validation as
// WorkflowService.RequestCancelActivityExecution, and routes the operation to the shard that owns the activity.
type requestCancelActivityExecutionProcessor struct {
	validator startRequestValidator
}

func (p requestCancelActivityExecutionProcessor) ProcessInput(
	ctx chasm.NexusOperationProcessorContext,
	req *activitypb.RequestCancelActivityExecutionRequest,
) (*chasm.NexusOperationProcessorResult, error) {
	if req.GetFrontendRequest() == nil {
		return nil, serviceerror.NewInvalidArgument("Request is empty")
	}
	config := p.validator.config
	nsName := ctx.Namespace.Name().String()
	if !config.Enabled(nsName) {
		return nil, ErrStandaloneActivityDisabled
	}
	if !config.EnableInternalNexusOperations(nsName) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	frontendReq := req.GetFrontendRequest()
	if err := validateInternalRequest(ctx, &req.NamespaceId, &frontendReq.Namespace); err != nil {
		return nil, err
	}
	if frontendReq.GetRequestId() != "" && frontendReq.GetRequestId() != ctx.RequestID {
		return nil, serviceerror.NewInvalidArgument("RequestID should not be set on the request")
	}
	frontendReq.RequestId = ctx.RequestID
	if err := validateAndNormalizeRequestCancelActivityExecutionRequest(
		frontendReq,
		config.MaxIDLengthLimit(),
		config.BlobSizeLimitError,
		config.BlobSizeLimitWarn,
		p.validator.logger,
	); err != nil {
		return nil, err
	}
	return &chasm.NexusOperationProcessorResult{
		RoutingKey: chasm.NexusOperationRoutingKeyExecution{
			NamespaceID: req.GetNamespaceId(),
			BusinessID:  frontendReq.GetActivityId(),
		},
	}, nil
}

// terminateActivityExecutionProcessor validates TerminateActivityExecution input, with the same validation as
// WorkflowService.TerminateActivityExecution, and routes the operation to the shard that owns the activity.
type terminateActivityExecutionProcessor struct {
	validator startRequestValidator
}

func (p terminateActivityExecutionProcessor) ProcessInput(
	ctx chasm.NexusOperationProcessorContext,
	req *activitypb.TerminateActivityExecutionRequest,
) (*chasm.NexusOperationProcessorResult, error) {
	if req.GetFrontendRequest() == nil {
		return nil, serviceerror.NewInvalidArgument("Request is empty")
	}
	config := p.validator.config
	nsName := ctx.Namespace.Name().String()
	if !config.Enabled(nsName) {
		return nil, ErrStandaloneActivityDisabled
	}
	if !config.EnableInternalNexusOperations(nsName) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	frontendReq := req.GetFrontendRequest()
	if err := validateInternalRequest(ctx, &req.NamespaceId, &frontendReq.Namespace); err != nil {
		return nil, err
	}
	if frontendReq.GetRequestId() != "" && frontendReq.GetRequestId() != ctx.RequestID {
		return nil, serviceerror.NewInvalidArgument("RequestID should not be set on the request")
	}
	frontendReq.RequestId = ctx.RequestID
	if err := validateAndNormalizeTerminateActivityExecutionRequest(
		frontendReq,
		config.MaxIDLengthLimit(),
		config.BlobSizeLimitError,
		config.BlobSizeLimitWarn,
		p.validator.logger,
	); err != nil {
		return nil, err
	}
	return &chasm.NexusOperationProcessorResult{
		RoutingKey: chasm.NexusOperationRoutingKeyExecution{
			NamespaceID: req.GetNamespaceId(),
			BusinessID:  frontendReq.GetActivityId(),
		},
	}, nil
}

func newInternalNexusService(h *handler) *nexus.Service {
	svc := nexus.NewService(InternalNexusService.ServiceName)
	svc.MustRegister(
		&startActivityExecutionOperation{handler: h},
		&requestCancelActivityExecutionOperation{handler: h},
		&terminateActivityExecutionOperation{handler: h},
	)
	return svc
}

func newInternalNexusServiceProcessor(validator startRequestValidator) *chasm.NexusServiceProcessor {
	sp := chasm.NewNexusServiceProcessor(InternalNexusService.ServiceName)
	sp.MustRegisterOperation(
		InternalNexusService.StartActivityExecution.Name(),
		chasm.NewRegisterableNexusOperationProcessor(startActivityExecutionProcessor{validator: validator}, chasm.WithInternalCallersOnly()),
	)
	sp.MustRegisterOperation(
		InternalNexusService.RequestCancelActivityExecution.Name(),
		chasm.NewRegisterableNexusOperationProcessor(requestCancelActivityExecutionProcessor{validator: validator}, chasm.WithInternalCallersOnly()),
	)
	sp.MustRegisterOperation(
		InternalNexusService.TerminateActivityExecution.Name(),
		chasm.NewRegisterableNexusOperationProcessor(terminateActivityExecutionProcessor{validator: validator}, chasm.WithInternalCallersOnly()),
	)
	return sp
}
