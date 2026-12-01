package scheduler

import (
	"cmp"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/nexusoperation"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	commonnexus "go.temporal.io/server/common/nexus"
	sdkconverter "go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Activity actions are started, canceled and terminated through the activity library's internal ActivityService operations on
// the __temporal_system Nexus endpoint, which only server components can call. Each operation is tracked by an
// Operation child of the Invoker, which implements nexusoperation.OperationStore to apply operation outcomes to the
// scheduler's start and completion bookkeeping:
//
//   - A start operation is keyed by its BufferedStart's request ID, which is also the operation's request ID and
//     therefore the activity start's request ID. It completes when the activity closes.
//   - A cancel or terminate operation is keyed by cancelOperationKeyPrefix or terminateOperationKeyPrefix and the run
//     ID of the activity it targets, which is recorded in the operation's parent data. Both complete synchronously.

var _ nexusoperation.OperationStore = (*Invoker)(nil)

const (
	activityCancelRequestIDPrefix    = "schedule-cancel-"
	activityTerminateRequestIDPrefix = "schedule-terminate-"
	cancelOperationKeyPrefix         = "cancel/"
	terminateOperationKeyPrefix      = "terminate/"
)

func newInternalActivityOperation(
	ctx chasm.MutableContext,
	now time.Time,
	operation string,
	requestID string,
	scheduleToStartTimeout time.Duration,
	parentData *anypb.Any,
) (*nexusoperation.Operation, error) {
	op := nexusoperation.NewOperation(&nexusoperationpb.OperationState{
		Endpoint:      commonnexus.SystemEndpoint,
		Service:       activity.InternalNexusService.ServiceName,
		Operation:     operation,
		ScheduledTime: timestamppb.New(now),
		RequestId:     requestID,
		ParentData:    parentData,
	})
	if scheduleToStartTimeout > 0 {
		op.ScheduleToStartTimeout = durationpb.New(scheduleToStartTimeout)
	}
	if err := nexusoperation.TransitionScheduled.Apply(op, ctx, nexusoperation.EventScheduled{}); err != nil {
		return nil, err
	}
	return op, nil
}

func (i *Invoker) addOperation(ctx chasm.MutableContext, key string, op *nexusoperation.Operation) {
	if i.Operations == nil {
		i.Operations = make(chasm.Map[string, *nexusoperation.Operation])
	}
	i.Operations[key] = chasm.NewComponentField(ctx, op)
}

func isTerminateOperation(op *nexusoperation.Operation) bool {
	return op.GetOperation() == activity.InternalNexusService.TerminateActivityExecution.Name()
}

func isCancelOperation(op *nexusoperation.Operation) bool {
	return op.GetOperation() == activity.InternalNexusService.RequestCancelActivityExecution.Name()
}

// isTargetOperation reports whether op cancels or terminates a running action, rather than starting one.
func isTargetOperation(op *nexusoperation.Operation) bool {
	return isCancelOperation(op) || isTerminateOperation(op)
}

func targetOperationKey(op *nexusoperation.Operation, target *schedulespb.ActionExecution) string {
	if isCancelOperation(op) {
		return cancelOperationKeyPrefix + actionRunID(target)
	}
	return terminateOperationKeyPrefix + actionRunID(target)
}

// dispatchNexusStarts creates a start Operation for each Activity start that is ready for execution and not yet
// dispatched. The Operation's invocation task performs the start, retrying until the start's catchup deadline, after
// which the start is dropped.
func (i *Invoker) dispatchNexusStarts(ctx chasm.MutableContext) error {
	scheduler := i.Scheduler.Get(ctx)
	now := ctx.Now(i)
	tweakables := tweakablesFromContext(ctx)
	dispatched := 0
	for _, start := range i.GetBufferedStarts() {
		if !isActivityStart(start) || start.GetAttempt() < 1 || startRunID(start) != "" || start.GetCompleted() != nil {
			continue
		}
		if _, ok := i.Operations[start.GetRequestId()]; ok {
			continue
		}
		// Bounds start retries by the catchup deadline, as for Workflow starts.
		timeout := max(startDeadline(now, scheduler, start, tweakables).Sub(now), time.Second)
		op, err := newInternalActivityOperation(
			ctx, now, activity.InternalNexusService.StartActivityExecution.Name(), start.GetRequestId(), timeout, nil)
		if err != nil {
			return err
		}
		i.addOperation(ctx, start.GetRequestId(), op)
		dispatched++
	}
	if dispatched > 0 {
		i.getOrCreateEventLog(ctx).LogEvent(ctx, fmt.Sprintf("dispatched %d start(s) via system Nexus endpoint", dispatched))
	}
	return nil
}

// requestCancelNexusActions creates a cancel Operation for each of the given running actions. The action completes
// when the activity closes, as reported to its start Operation.
func (i *Invoker) requestCancelNexusActions(ctx chasm.MutableContext, targets []*schedulespb.ActionExecution) error {
	return i.addTargetOperations(ctx, targets, activity.InternalNexusService.RequestCancelActivityExecution.Name(),
		cancelOperationKeyPrefix, activityCancelRequestIDPrefix)
}

// requestTerminateNexusActions creates a terminate Operation for each of the given running actions. The action
// completes when the activity closes, as reported to its start Operation.
func (i *Invoker) requestTerminateNexusActions(ctx chasm.MutableContext, targets []*schedulespb.ActionExecution) error {
	return i.addTargetOperations(ctx, targets, activity.InternalNexusService.TerminateActivityExecution.Name(),
		terminateOperationKeyPrefix, activityTerminateRequestIDPrefix)
}

// addTargetOperations creates an Operation for each target that doesn't already have one pending. The request ID is
// stable per run, so a repeated request is idempotent.
func (i *Invoker) addTargetOperations(
	ctx chasm.MutableContext,
	targets []*schedulespb.ActionExecution,
	operation string,
	keyPrefix string,
	requestIDPrefix string,
) error {
	now := ctx.Now(i)
	for _, target := range targets {
		runID := actionRunID(target)
		key := keyPrefix + runID
		if _, ok := i.Operations[key]; ok {
			continue
		}
		parentData, err := anypb.New(target)
		if err != nil {
			return serviceerror.NewInternalf("failed to encode %s target: %v", operation, err)
		}
		op, err := newInternalActivityOperation(ctx, now, operation, requestIDPrefix+runID, 0, parentData)
		if err != nil {
			return err
		}
		i.addOperation(ctx, key, op)
	}
	return nil
}

func (i *Invoker) bufferedStartForRequest(requestID string) *schedulespb.BufferedStart {
	for _, start := range i.GetBufferedStarts() {
		if start.GetRequestId() == requestID {
			return start
		}
	}
	return nil
}

// NexusOperationInvocationData builds the internal ActivityService request of the operation.
func (i *Invoker) NexusOperationInvocationData(ctx chasm.Context, op *nexusoperation.Operation) (nexusoperation.InvocationData, error) {
	scheduler := i.Scheduler.Get(ctx)
	var request proto.Message
	if isTargetOperation(op) {
		target := &schedulespb.ActionExecution{}
		if err := op.GetParentData().UnmarshalTo(target); err != nil {
			return nexusoperation.InvocationData{}, serviceerror.NewInternalf("failed to decode operation target: %v", err)
		}
		// Namespace fields and the request ID are populated by the operation processor from the operation context.
		// Both requests target the recorded run, so a delayed request can't affect a newer run that reuses the
		// activity ID.
		if isCancelOperation(op) {
			request = &activitypb.RequestCancelActivityExecutionRequest{
				FrontendRequest: &workflowservice.RequestCancelActivityExecutionRequest{
					ActivityId: actionExecutionID(target),
					RunId:      actionRunID(target),
					Identity:   scheduler.identity(),
					Reason:     "canceled by schedule overlap policy",
				},
			}
		} else {
			request = &activitypb.TerminateActivityExecutionRequest{
				FrontendRequest: &workflowservice.TerminateActivityExecutionRequest{
					ActivityId: actionExecutionID(target),
					RunId:      actionRunID(target),
					Identity:   scheduler.identity(),
					Reason:     "terminated by schedule overlap policy",
				},
			}
		}
	} else {
		start := i.bufferedStartForRequest(op.GetRequestId())
		if start == nil {
			return nexusoperation.InvocationData{}, serviceerror.NewNotFoundf("buffered start %s not found", op.GetRequestId())
		}
		if !scheduler.isActivityAction() {
			return nexusoperation.InvocationData{}, serviceerror.NewFailedPrecondition("schedule action is not an activity")
		}
		request = &activitypb.StartActivityExecutionRequest{
			FrontendRequest:    scheduler.newStartActivityRequest(start),
			ScheduledById:      scheduler.ScheduleId,
			ScheduledStartTime: start.GetNominalTime(),
		}
	}
	payloads, err := sdkconverter.PreferProtoDataConverter.ToPayloads(request)
	if err != nil {
		return nexusoperation.InvocationData{}, serviceerror.NewInternalf("failed to encode activity operation request: %v", err)
	}
	return nexusoperation.InvocationData{Input: payloads.GetPayloads()[0]}, nil
}

// OnNexusOperationStarted records the started activity, as recordExecuteResult does for a successful workflow start.
func (i *Invoker) OnNexusOperationStarted(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	operationToken string,
	startTime *time.Time,
	links []*commonpb.Link,
) error {
	if err := nexusoperation.TransitionStarted.Apply(op, ctx, nexusoperation.EventStarted{
		OperationToken: operationToken,
		StartTime:      startTime,
	}); err != nil {
		return err
	}
	if isTargetOperation(op) {
		return serviceerror.NewInternalf("%s operation started asynchronously", op.GetOperation())
	}

	start := i.bufferedStartForRequest(op.GetRequestId())
	if start == nil {
		return nil
	}
	var runID string
	for _, link := range links {
		if a := link.GetActivity(); a != nil {
			runID = a.GetRunId()
			break
		}
	}
	if runID == "" {
		return serviceerror.NewInternalf("activity start operation %s returned no activity link", op.GetRequestId())
	}
	started := op.GetStartedTime()
	completedStart := &schedulespb.BufferedStart{
		RequestId: start.GetRequestId(),
		RunId:     runID,
		StartTime: started,
	}

	scheduler := i.Scheduler.Get(ctx)
	newlyStarted, _, latestStartTime, startOnlyActions := i.recordExecuteResult(ctx, &executeResult{
		CompletedStarts: []*schedulespb.BufferedStart{completedStart},
	})
	scheduler.advanceLastEventTimeTo(latestStartTime)
	scheduler.recordStartOnlyActions(ctx, startOnlyActions)
	scheduler.recordActionResult(&schedulerActionResult{actionCount: int64(newlyStarted)})
	if newlyStarted > 0 {
		metricsHandler := newTaggedMetricsHandler(ctx.MetricsHandler(), scheduler)
		metricsHandler.WithTags(metrics.StringTag(metrics.ScheduleActionTypeTag, metrics.ScheduleActionStartActivity)).
			Counter(metrics.ScheduleActionSuccess.Name()).Record(1)
		// Record time taken from action eligible to activity started, as for Workflow starts.
		if !start.GetManual() {
			startedAt := started.AsTime()
			desiredTime := cmp.Or(start.GetDesiredTime(), start.GetActualTime())
			metricsHandler.Timer(metrics.ScheduleActionDelay.Name()).Record(startedAt.Sub(desiredTime.AsTime()))
			metricsHandler.Timer(metrics.ScheduleActionE2EDelay.Name()).Record(startedAt.Sub(start.GetActualTime().AsTime()))
		}
	}
	return nil
}

func (i *Invoker) OnNexusOperationCompleted(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	result *commonpb.Payload,
	_ []*commonpb.Link,
) error {
	if err := nexusoperation.TransitionSucceeded.Apply(op, ctx, nexusoperation.EventSucceeded{Result: result}); err != nil {
		return err
	}
	if isTargetOperation(op) {
		return i.completeTargetOperation(ctx, op, nil)
	}
	return i.completeNexusAction(ctx, op, &persistencespb.ChasmNexusCompletion{
		Outcome: &persistencespb.ChasmNexusCompletion_Success{Success: result},
	})
}

func (i *Invoker) OnNexusOperationFailed(ctx chasm.MutableContext, op *nexusoperation.Operation, cause *failurepb.Failure) error {
	started := op.GetStatus() == nexusoperationpb.OPERATION_STATUS_STARTED
	if err := nexusoperation.TransitionFailed.Apply(op, ctx, nexusoperation.EventFailed{Failure: cause}); err != nil {
		return err
	}
	return i.onNexusOperationUnsuccessful(ctx, op, started, cause)
}

func (i *Invoker) OnNexusOperationCanceled(ctx chasm.MutableContext, op *nexusoperation.Operation, cause *failurepb.Failure) error {
	started := op.GetStatus() == nexusoperationpb.OPERATION_STATUS_STARTED
	if err := nexusoperation.TransitionCanceled.Apply(op, ctx, nexusoperation.EventCanceled{Failure: cause}); err != nil {
		return err
	}
	return i.onNexusOperationUnsuccessful(ctx, op, started, cause)
}

func (i *Invoker) OnNexusOperationTimedOut(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	cause *failurepb.Failure,
	fromAttempt bool,
) error {
	started := op.GetStatus() == nexusoperationpb.OPERATION_STATUS_STARTED
	if err := nexusoperation.TransitionTimedOut.Apply(op, ctx, nexusoperation.EventTimedOut{
		Failure:     cause,
		FromAttempt: fromAttempt,
	}); err != nil {
		return err
	}
	return i.onNexusOperationUnsuccessful(ctx, op, started, cause)
}

// onNexusOperationUnsuccessful handles an operation that failed, was canceled, or timed out. For a started start
// operation, that's the activity's outcome. Otherwise, the start, cancel or terminate request itself failed.
func (i *Invoker) onNexusOperationUnsuccessful(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	started bool,
	cause *failurepb.Failure,
) error {
	if isTargetOperation(op) {
		return i.completeTargetOperation(ctx, op, cause)
	}
	if !started {
		return i.failNexusStart(ctx, op, cause)
	}
	return i.completeNexusAction(ctx, op, &persistencespb.ChasmNexusCompletion{
		Outcome: &persistencespb.ChasmNexusCompletion_Failure{Failure: cause},
	})
}

// The scheduler never cancels its Operations; activities are canceled with the RequestCancelActivityExecution
// operation instead.
func (i *Invoker) OnNexusOperationCancellationCompleted(chasm.MutableContext, *nexusoperation.Operation) error {
	return nil
}

func (i *Invoker) OnNexusOperationCancellationFailed(chasm.MutableContext, *nexusoperation.Operation, *failurepb.Failure) error {
	return nil
}

func (i *Invoker) WorkflowTypeName() string {
	return ""
}

// completeNexusAction routes a start operation's terminal outcome, which is the activity's, through the same path as
// a workflow's completion callback, then drops the Operation, which is no longer needed.
func (i *Invoker) completeNexusAction(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	completion *persistencespb.ChasmNexusCompletion,
) error {
	requestID := op.GetRequestId()
	delete(i.Operations, requestID)
	completion.RequestId = requestID
	completion.CloseTime = op.GetClosedTime()
	return i.Scheduler.Get(ctx).HandleNexusCompletion(ctx, completion)
}

// failNexusStart drops a start whose operation failed before the activity started, as recordExecuteResult does for
// a non-retryable start failure.
func (i *Invoker) failNexusStart(ctx chasm.MutableContext, op *nexusoperation.Operation, cause *failurepb.Failure) error {
	requestID := op.GetRequestId()
	delete(i.Operations, requestID)
	start := i.bufferedStartForRequest(requestID)
	if start == nil {
		return nil
	}
	scheduler := i.Scheduler.Get(ctx)
	ctx.Logger().Error("failed to start scheduled activity",
		tag.RequestID(requestID), tag.ScheduleID(scheduler.ScheduleId), tag.NewStringTag("failure", cause.GetMessage()))
	newTaggedMetricsHandler(ctx.MetricsHandler(), scheduler).
		WithTags(metrics.StringTag(metrics.ScheduleActionTypeTag, metrics.ScheduleActionStartActivity)).
		Counter(metrics.ScheduleActionErrors.Name()).Record(1)
	i.recordExecuteResult(ctx, &executeResult{FailedStarts: []*schedulespb.BufferedStart{start}})
	return nil
}

// completeTargetOperation drops a finished cancel or terminate Operation. A non-nil cause means the request failed,
// e.g. because the activity already closed.
func (i *Invoker) completeTargetOperation(ctx chasm.MutableContext, op *nexusoperation.Operation, cause *failurepb.Failure) error {
	target := &schedulespb.ActionExecution{}
	if err := op.GetParentData().UnmarshalTo(target); err != nil {
		return serviceerror.NewInternalf("failed to decode operation target: %v", err)
	}
	delete(i.Operations, targetOperationKey(op, target))
	verb, errorsMetric := "terminate", metrics.ScheduleTerminateWorkflowErrors
	if isCancelOperation(op) {
		verb, errorsMetric = "cancel", metrics.ScheduleCancelWorkflowErrors
	}
	if cause == nil {
		i.getOrCreateEventLog(ctx).LogEvent(ctx, fmt.Sprintf("requested %s of activity: %s", verb, actionExecutionID(target)))
		return nil
	}
	scheduler := i.Scheduler.Get(ctx)
	ctx.Logger().Info(fmt.Sprintf("failed to %s scheduled activity", verb),
		tag.ActivityID(actionExecutionID(target)), tag.ScheduleID(scheduler.ScheduleId), tag.NewStringTag("failure", cause.GetMessage()))
	newTaggedMetricsHandler(ctx.MetricsHandler(), scheduler).
		WithTags(metrics.StringTag(metrics.ScheduleActionTypeTag, metrics.ScheduleActionStartActivity)).
		Counter(errorsMetric.Name()).Record(1)
	return nil
}
