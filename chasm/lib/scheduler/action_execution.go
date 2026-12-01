package scheduler

import (
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// A BufferedStart identifies its execution through the typed ActionExecution. Activity starts only use the typed
// reference. Workflow starts also populate the legacy workflow_id/run_id fields, and records written before the typed
// reference existed only have those, so readers fall back to them.

// setStartExecutionID sets the ID of the execution a buffered start will create.
func setStartExecutionID(start *schedulespb.BufferedStart, isActivity bool, id string) {
	if isActivity {
		start.ActionExecution = &schedulespb.ActionExecution{
			Execution: &schedulespb.ActionExecution_ActivityExecution{
				ActivityExecution: &commonpb.ActivityExecution{ActivityId: id},
			},
		}
		return
	}
	start.WorkflowId = id
	start.ActionExecution = &schedulespb.ActionExecution{
		Execution: &schedulespb.ActionExecution_WorkflowExecution{
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id},
		},
	}
}

// setStartRunID records the run ID of a buffered start's execution once it has started.
func setStartRunID(start *schedulespb.BufferedStart, runID string) {
	switch e := start.GetActionExecution().GetExecution().(type) {
	case *schedulespb.ActionExecution_ActivityExecution:
		e.ActivityExecution.RunId = runID
		return
	case *schedulespb.ActionExecution_WorkflowExecution:
		e.WorkflowExecution.RunId = runID
	}
	start.RunId = runID
}

// isActivityStart reports whether a buffered start targets an Activity execution.
func isActivityStart(start *schedulespb.BufferedStart) bool {
	return start.GetActionExecution().GetActivityExecution() != nil
}

// startExecutionID returns the ID of the execution a buffered start targets.
func startExecutionID(start *schedulespb.BufferedStart) string {
	if a := start.GetActionExecution().GetActivityExecution(); a != nil {
		return a.GetActivityId()
	}
	if w := start.GetActionExecution().GetWorkflowExecution(); w != nil {
		return w.GetWorkflowId()
	}
	return start.GetWorkflowId()
}

// startRunID returns the run ID of a buffered start's execution, or empty if it hasn't started.
func startRunID(start *schedulespb.BufferedStart) string {
	if a := start.GetActionExecution().GetActivityExecution(); a != nil {
		return a.GetRunId()
	}
	if w := start.GetActionExecution().GetWorkflowExecution(); w != nil && w.GetRunId() != "" {
		return w.GetRunId()
	}
	return start.GetRunId()
}

// startActionExecution returns the typed reference to a buffered start's execution.
func startActionExecution(start *schedulespb.BufferedStart) *schedulespb.ActionExecution {
	if isActivityStart(start) {
		return start.GetActionExecution()
	}
	return &schedulespb.ActionExecution{
		Execution: &schedulespb.ActionExecution_WorkflowExecution{
			WorkflowExecution: &commonpb.WorkflowExecution{
				WorkflowId: startExecutionID(start),
				RunId:      startRunID(start),
			},
		},
	}
}

// terminalOutcome is the outcome of a closed execution, independent of the action's primitive.
type terminalOutcome int

const (
	outcomeCompleted terminalOutcome = iota
	outcomeFailed
	outcomeCanceled
	outcomeTerminated
	outcomeTimedOut
)

var (
	workflowStatusByOutcome = map[terminalOutcome]enumspb.WorkflowExecutionStatus{
		outcomeCompleted:  enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		outcomeFailed:     enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		outcomeCanceled:   enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
		outcomeTerminated: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		outcomeTimedOut:   enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
	}
	activityStatusByOutcome = map[terminalOutcome]enumspb.ActivityExecutionStatus{
		outcomeCompleted:  enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED,
		outcomeFailed:     enumspb.ACTIVITY_EXECUTION_STATUS_FAILED,
		outcomeCanceled:   enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED,
		outcomeTerminated: enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED,
		outcomeTimedOut:   enumspb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
	}
)

// outcomeFromNexusCompletion restores the outcome represented by a Nexus completion's success/failure union:
// success is completed, while failure details distinguish canceled, timed out, and terminated from a generic failure.
func outcomeFromNexusCompletion(info *persistencespb.ChasmNexusCompletion) (terminalOutcome, error) {
	switch outcome := info.GetOutcome().(type) {
	case *persistencespb.ChasmNexusCompletion_Success:
		return outcomeCompleted, nil
	case *persistencespb.ChasmNexusCompletion_Failure:
		if outcome.Failure == nil {
			return 0, serviceerror.NewInvalidArgument("invalid completion failure")
		}
		switch outcome.Failure.FailureInfo.(type) {
		case *failurepb.Failure_CanceledFailureInfo:
			return outcomeCanceled, nil
		case *failurepb.Failure_TimeoutFailureInfo:
			return outcomeTimedOut, nil
		case *failurepb.Failure_TerminatedFailureInfo:
			return outcomeTerminated, nil
		default:
			return outcomeFailed, nil
		}
	default:
		return 0, serviceerror.NewInvalidArgument("invalid completion outcome")
	}
}

// newCompletedResult records an outcome with the status type of the start's action. Workflow results also populate
// the legacy status field.
func newCompletedResult(isActivity bool, outcome terminalOutcome, closeTime *timestamppb.Timestamp) *schedulespb.CompletedResult {
	if isActivity {
		return &schedulespb.CompletedResult{
			CloseTime:    closeTime,
			ActionStatus: &schedulespb.CompletedResult_ActivityStatus{ActivityStatus: activityStatusByOutcome[outcome]},
		}
	}
	return newWorkflowCompletedResult(workflowStatusByOutcome[outcome], closeTime)
}

func newWorkflowCompletedResult(status enumspb.WorkflowExecutionStatus, closeTime *timestamppb.Timestamp) *schedulespb.CompletedResult {
	return &schedulespb.CompletedResult{
		Status:       status,
		CloseTime:    closeTime,
		ActionStatus: &schedulespb.CompletedResult_WorkflowStatus{WorkflowStatus: status},
	}
}

// completedWorkflowStatus returns the status of a Workflow result, falling back to the legacy field.
func completedWorkflowStatus(completed *schedulespb.CompletedResult) enumspb.WorkflowExecutionStatus {
	if s, ok := completed.GetActionStatus().(*schedulespb.CompletedResult_WorkflowStatus); ok {
		return s.WorkflowStatus
	}
	return completed.GetStatus()
}

// isFailedResult reports whether a result is a failure or timeout, the outcomes that trigger pause-on-failure.
func isFailedResult(completed *schedulespb.CompletedResult) bool {
	if s, ok := completed.GetActionStatus().(*schedulespb.CompletedResult_ActivityStatus); ok {
		return s.ActivityStatus == enumspb.ACTIVITY_EXECUTION_STATUS_FAILED ||
			s.ActivityStatus == enumspb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT
	}
	status := completedWorkflowStatus(completed)
	return status == enumspb.WORKFLOW_EXECUTION_STATUS_FAILED ||
		status == enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
}

// actionExecutionID returns the ID of the execution an action reference targets.
func actionExecutionID(action *schedulespb.ActionExecution) string {
	if a := action.GetActivityExecution(); a != nil {
		return a.GetActivityId()
	}
	return action.GetWorkflowExecution().GetWorkflowId()
}

// actionRunID returns the run ID of the execution an action reference targets.
func actionRunID(action *schedulespb.ActionExecution) string {
	if a := action.GetActivityExecution(); a != nil {
		return a.GetRunId()
	}
	return action.GetWorkflowExecution().GetRunId()
}
