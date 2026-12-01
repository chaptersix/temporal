package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
)

func TestStartExecutionReferences(t *testing.T) {
	t.Run("activity start uses only the typed reference", func(t *testing.T) {
		start := &schedulespb.BufferedStart{}
		setStartExecutionID(start, true, "activity-id")
		setStartRunID(start, "run-id")

		require.True(t, isActivityStart(start))
		require.Equal(t, "activity-id", startExecutionID(start))
		require.Equal(t, "run-id", startRunID(start))
		require.Empty(t, start.GetWorkflowId())
		require.Empty(t, start.GetRunId())
		require.Equal(t, "activity-id", startActionExecution(start).GetActivityExecution().GetActivityId())
	})

	t.Run("workflow start populates typed and legacy references", func(t *testing.T) {
		start := &schedulespb.BufferedStart{}
		setStartExecutionID(start, false, "workflow-id")
		setStartRunID(start, "run-id")

		require.False(t, isActivityStart(start))
		require.Equal(t, "workflow-id", start.GetWorkflowId())
		require.Equal(t, "run-id", start.GetRunId())
		require.Equal(t, "workflow-id", start.GetActionExecution().GetWorkflowExecution().GetWorkflowId())
		require.Equal(t, "run-id", start.GetActionExecution().GetWorkflowExecution().GetRunId())
	})

	t.Run("legacy workflow start falls back to legacy fields", func(t *testing.T) {
		start := &schedulespb.BufferedStart{WorkflowId: "workflow-id", RunId: "run-id"}

		require.False(t, isActivityStart(start))
		require.Equal(t, "workflow-id", startExecutionID(start))
		require.Equal(t, "run-id", startRunID(start))
		wf := startActionExecution(start).GetWorkflowExecution()
		require.Equal(t, "workflow-id", wf.GetWorkflowId())
		require.Equal(t, "run-id", wf.GetRunId())

		setStartRunID(start, "new-run-id")
		require.Equal(t, "new-run-id", start.GetRunId())
	})
}

func TestCompletedResultStatus(t *testing.T) {
	for _, tc := range []struct {
		outcome    terminalOutcome
		wantFailed bool
	}{
		{outcomeCompleted, false},
		{outcomeFailed, true},
		{outcomeCanceled, false},
		{outcomeTerminated, false},
		{outcomeTimedOut, true},
	} {
		workflowResult := newCompletedResult(false, tc.outcome, nil)
		require.Equal(t, workflowStatusByOutcome[tc.outcome], workflowResult.GetStatus())
		require.Equal(t, workflowStatusByOutcome[tc.outcome], completedWorkflowStatus(workflowResult))
		require.Equal(t, tc.wantFailed, isFailedResult(workflowResult))

		activityResult := newCompletedResult(true, tc.outcome, nil)
		require.Equal(t, activityStatusByOutcome[tc.outcome], activityResult.GetActivityStatus())
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED, activityResult.GetStatus())
		require.Equal(t, tc.wantFailed, isFailedResult(activityResult))
	}

	// Legacy Workflow results only have the legacy status.
	legacy := &schedulespb.CompletedResult{Status: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED}
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, completedWorkflowStatus(legacy))
	require.True(t, isFailedResult(legacy))
}
