package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/chasm/lib/activity"
	activityinternalpb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	chasmscheduler "go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/common/dynamicconfig"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ScheduleActivitySuite covers schedules whose action starts a standalone Activity. The CHASM scheduler starts and
// terminates activities through the activity library's internal ActivityService operations on the __temporal_system
// Nexus endpoint, and tracks completion through the start operation.
type ScheduleActivitySuite struct {
	parallelsuite.Suite[*ScheduleActivitySuite]
}

func TestScheduleActivitySuite(t *testing.T) {
	parallelsuite.Run(t, &ScheduleActivitySuite{})
}

func newScheduleActivityEnv(t *testing.T, enabled bool) *testcore.TestEnv {
	env := newScheduleEnv(t, scheduleCommonOpts(t)...)
	ns := []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()},
		Value:       enabled,
	}}
	on := []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()},
		Value:       true,
	}}
	cluster := env.GetTestCluster()
	cluster.OverrideDynamicConfig(t, dynamicconfig.EnableChasm, on)
	cluster.OverrideDynamicConfig(t, activity.Enabled, on)
	cluster.OverrideDynamicConfig(t, activity.EnableInternalNexusOperations, on)
	cluster.OverrideDynamicConfig(t, chasmscheduler.EnableActivityActions, ns)
	return env
}

// startActivityAction builds a start_activity action with a single attempt, so a worker failure is terminal.
func startActivityAction(activityID, activityType, taskQueue string) *schedulepb.ScheduleAction {
	return &schedulepb.ScheduleAction{
		Action: &schedulepb.ScheduleAction_StartActivity{
			StartActivity: &activitypb.NewActivityExecutionInfo{
				ActivityId:          activityID,
				ActivityType:        &commonpb.ActivityType{Name: activityType},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				StartToCloseTimeout: durationpb.New(time.Minute),
				RetryPolicy:         &commonpb.RetryPolicy{MaximumAttempts: 1},
				Input:               payloads.EncodeString("scheduled-input"),
			},
		},
	}
}

// createActivitySchedule creates a paused schedule that only runs when triggered.
func createActivitySchedule(
	ctx context.Context,
	t *testing.T,
	env *testcore.TestEnv,
	sid string,
	action *schedulepb.ScheduleAction,
	policies *schedulepb.SchedulePolicies,
) error {
	_, err := env.FrontendClient().CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{
		Namespace:  env.Namespace().String(),
		ScheduleId: sid,
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval:  []*schedulepb.IntervalSpec{{Interval: durationpb.New(24 * time.Hour)}},
				StartTime: timestamppb.New(time.Now().Add(365 * 24 * time.Hour)),
			},
			Action:   action,
			Policies: policies,
			State:    &schedulepb.ScheduleState{Paused: true},
		},
		Identity:  "test",
		RequestId: uuid.NewString(),
	})
	return err
}

func describeSchedule(ctx context.Context, t require.TestingT, env *testcore.TestEnv, sid string) *workflowservice.DescribeScheduleResponse {
	resp, err := env.FrontendClient().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{
		Namespace:  env.Namespace().String(),
		ScheduleId: sid,
	})
	require.NoError(t, err)
	return resp
}

func activityResults(resp *workflowservice.DescribeScheduleResponse) []*schedulepb.ActivityScheduleActionResult {
	var results []*schedulepb.ActivityScheduleActionResult
	for _, action := range resp.GetInfo().GetRecentActions() {
		if r := action.GetActivityResult(); r != nil {
			results = append(results, r)
		}
	}
	return results
}

func pollScheduledActivity(ctx context.Context, t *testing.T, env *testcore.TestEnv, taskQueue string) *workflowservice.PollActivityTaskQueueResponse {
	t.Helper()
	var task *workflowservice.PollActivityTaskQueueResponse
	await.Require(ctx, t, func(at *await.T) {
		pollCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		resp, err := env.FrontendClient().PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Identity:  "scheduled-activity-worker",
		})
		require.NoError(at, err)
		require.NotEmpty(at, resp.GetTaskToken())
		task = resp
	}, 30*time.Second, 100*time.Millisecond)
	return task
}

func awaitRunningActivities(ctx context.Context, t *testing.T, env *testcore.TestEnv, sid string, n int) []*commonpb.Execution {
	t.Helper()
	var running []*commonpb.Execution
	await.Require(ctx, t, func(at *await.T) {
		running = describeSchedule(ctx, at, env, sid).GetInfo().GetRunningExecutions()
		require.Len(at, running, n)
	}, 30*time.Second, 100*time.Millisecond)
	for _, execution := range running {
		require.Equal(t, enumspb.EXECUTION_TYPE_ACTIVITY, execution.GetType())
	}
	return running
}

func awaitActivityStatuses(ctx context.Context, t *testing.T, env *testcore.TestEnv, sid string, want ...enumspb.ActivityExecutionStatus) []*schedulepb.ActivityScheduleActionResult {
	t.Helper()
	var results []*schedulepb.ActivityScheduleActionResult
	await.Require(ctx, t, func(at *await.T) {
		results = activityResults(describeSchedule(ctx, at, env, sid))
		var got []enumspb.ActivityExecutionStatus
		for _, r := range results {
			got = append(got, r.GetStatus())
		}
		require.Equal(at, want, got)
	}, 30*time.Second, 100*time.Millisecond)
	return results
}

func (s *ScheduleActivitySuite) TestCompletes() {
	t := s.T()
	env := newScheduleActivityEnv(t, true)
	ctx := chasmContextFactory(s.Context())
	sid := testcore.RandomizeStr("sched-saa")
	activityID := testcore.RandomizeStr("saa")
	taskQueue := testcore.RandomizeStr("saa-tq")

	require.NoError(t, createActivitySchedule(ctx, t, env, sid, startActivityAction(activityID, "scheduled-activity", taskQueue), nil))
	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_SKIP))

	task := pollScheduledActivity(ctx, t, env, taskQueue)
	require.Equal(t, "scheduled-activity", task.GetActivityType().GetName())
	running := awaitRunningActivities(ctx, t, env, sid, 1)
	require.Equal(t, task.GetActivityId(), running[0].GetBusinessId())
	require.Equal(t, task.GetActivityRunId(), running[0].GetRunId())

	// SKIP: a trigger while the action runs is skipped.
	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_SKIP))
	await.Require(ctx, t, func(at *await.T) {
		require.Equal(at, int64(1), describeSchedule(ctx, at, env, sid).GetInfo().GetOverlapSkipped())
	}, 30*time.Second, 100*time.Millisecond)

	_, err := env.FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Result:    payloads.EncodeString("done"),
		Identity:  "scheduled-activity-worker",
	})
	require.NoError(t, err)

	results := awaitActivityStatuses(ctx, t, env, sid, enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED)
	require.Equal(t, task.GetActivityRunId(), results[0].GetExecution().GetRunId())
	desc := describeSchedule(ctx, t, env, sid)
	require.Empty(t, desc.GetInfo().GetRunningExecutions())
	require.Equal(t, int64(1), desc.GetInfo().GetActionCount())

	// The started activity is indexed by the scheduler-managed search attributes.
	await.Require(ctx, t, func(at *await.T) {
		resp, err := env.FrontendClient().ListActivityExecutions(ctx, &workflowservice.ListActivityExecutionsRequest{
			Namespace: env.Namespace().String(),
			Query: fmt.Sprintf("%s = '%s' AND %s IS NOT NULL",
				sadefs.TemporalScheduledById, sid, sadefs.TemporalScheduledStartTime),
		})
		require.NoError(at, err)
		require.Len(at, resp.GetExecutions(), 1)
		require.Equal(at, task.GetActivityRunId(), resp.GetExecutions()[0].GetRunId())
	}, 30*time.Second, 200*time.Millisecond)

	// The schedule is indexed by its action type.
	await.Require(ctx, t, func(at *await.T) {
		resp, err := env.FrontendClient().ListSchedules(ctx, &workflowservice.ListSchedulesRequest{
			Namespace: env.Namespace().String(),
			Query:     fmt.Sprintf("%s = 'start_activity'", chasmscheduler.ScheduleActionTypeName),
		})
		require.NoError(at, err)
		require.Len(at, resp.GetSchedules(), 1)
		require.Equal(at, sid, resp.GetSchedules()[0].GetScheduleId())
		require.Equal(at, "scheduled-activity", resp.GetSchedules()[0].GetInfo().GetActivityInfo().GetActivityType().GetName())
	}, 30*time.Second, 200*time.Millisecond)
}

func (s *ScheduleActivitySuite) TestPauseOnFailure() {
	t := s.T()
	env := newScheduleActivityEnv(t, true)
	ctx := chasmContextFactory(s.Context())
	sid := testcore.RandomizeStr("sched-saa-fail")
	taskQueue := testcore.RandomizeStr("saa-tq")

	require.NoError(t, createActivitySchedule(ctx, t, env, sid,
		startActivityAction(testcore.RandomizeStr("saa"), "scheduled-activity", taskQueue),
		&schedulepb.SchedulePolicies{PauseOnFailure: true}))
	// Unpause so pause-on-failure is observable; the spec start time keeps the schedule from firing on its own.
	patchSchedule(ctx, t, env, sid, &schedulepb.SchedulePatch{Unpause: "test"})
	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_SKIP))

	task := pollScheduledActivity(ctx, t, env, taskQueue)
	awaitRunningActivities(ctx, t, env, sid, 1)
	_, err := env.FrontendClient().RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Failure: &failurepb.Failure{
			Message:     "scheduled activity failed",
			FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NonRetryable: true}},
		},
		Identity: "scheduled-activity-worker",
	})
	require.NoError(t, err)

	awaitActivityStatuses(ctx, t, env, sid, enumspb.ACTIVITY_EXECUTION_STATUS_FAILED)
	await.Require(ctx, t, func(at *await.T) {
		require.True(at, describeSchedule(ctx, at, env, sid).GetSchedule().GetState().GetPaused())
	}, 30*time.Second, 100*time.Millisecond)
}

func (s *ScheduleActivitySuite) TestCancelOther() {
	t := s.T()
	env := newScheduleActivityEnv(t, true)
	ctx := chasmContextFactory(s.Context())
	sid := testcore.RandomizeStr("sched-saa-cancel")
	taskQueue := testcore.RandomizeStr("saa-tq")

	require.NoError(t, createActivitySchedule(ctx, t, env, sid,
		startActivityAction(testcore.RandomizeStr("saa"), "scheduled-activity", taskQueue),
		&schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER}))

	// The first activity is never polled, so cancellation completes immediately.
	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED))
	first := awaitRunningActivities(ctx, t, env, sid, 1)[0]
	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED))

	results := awaitActivityStatuses(ctx, t, env, sid,
		enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED, enumspb.ACTIVITY_EXECUTION_STATUS_RUNNING)
	require.Equal(t, first.GetRunId(), results[0].GetExecution().GetRunId())
	second := pollScheduledActivity(ctx, t, env, taskQueue)
	require.Equal(t, results[1].GetExecution().GetRunId(), second.GetActivityRunId())
}

func (s *ScheduleActivitySuite) TestTerminateOther() {
	t := s.T()
	env := newScheduleActivityEnv(t, true)
	ctx := chasmContextFactory(s.Context())
	sid := testcore.RandomizeStr("sched-saa-terminate")
	taskQueue := testcore.RandomizeStr("saa-tq")

	require.NoError(t, createActivitySchedule(ctx, t, env, sid,
		startActivityAction(testcore.RandomizeStr("saa"), "scheduled-activity", taskQueue),
		&schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER}))

	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED))
	first := pollScheduledActivity(ctx, t, env, taskQueue)
	awaitRunningActivities(ctx, t, env, sid, 1)
	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED))

	results := awaitActivityStatuses(ctx, t, env, sid,
		enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED, enumspb.ACTIVITY_EXECUTION_STATUS_RUNNING)
	require.Equal(t, first.GetActivityRunId(), results[0].GetExecution().GetRunId())
	second := pollScheduledActivity(ctx, t, env, taskQueue)
	require.Equal(t, results[1].GetExecution().GetRunId(), second.GetActivityRunId())
}

func (s *ScheduleActivitySuite) TestRejectedWhenDisabled() {
	t := s.T()
	env := newScheduleActivityEnv(t, false)
	ctx := chasmContextFactory(s.Context())

	err := createActivitySchedule(ctx, t, env, testcore.RandomizeStr("sched-saa-disabled"),
		startActivityAction(testcore.RandomizeStr("saa"), "scheduled-activity", testcore.RandomizeStr("saa-tq")), nil)
	require.ErrorContains(t, err, "start_activity schedule actions are not enabled")
}

func (s *ScheduleActivitySuite) TestStartDelay() {
	t := s.T()
	env := newScheduleActivityEnv(t, true)
	ctx := chasmContextFactory(s.Context())
	sid := testcore.RandomizeStr("sched-saa-delay")
	activityID := testcore.RandomizeStr("saa")

	action := startActivityAction(activityID, "scheduled-activity", testcore.RandomizeStr("saa-tq"))
	action.GetStartActivity().StartDelay = durationpb.New(time.Hour)
	require.NoError(t, createActivitySchedule(ctx, t, env, sid, action, nil))
	patchSchedule(ctx, t, env, sid, triggerPatch(enumspb.SCHEDULE_OVERLAP_POLICY_SKIP))

	// The activity is started, and its first task is delayed.
	running := awaitRunningActivities(ctx, t, env, sid, 1)[0]
	activityDesc, err := env.FrontendClient().DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace:  env.Namespace().String(),
		ActivityId: running.GetBusinessId(),
		RunId:      running.GetRunId(),
	})
	require.NoError(t, err)
	require.Equal(t, time.Hour, activityDesc.GetInfo().GetStartDelay().AsDuration())
}

// TestWorkflowCannotCallInternalOperations verifies that the internal ActivityService operations the scheduler uses
// can't be scheduled from a workflow, so workflows can't set the server-only fields of their requests.
func (s *ScheduleActivitySuite) TestWorkflowCannotCallInternalOperations() {
	t := s.T()
	env := newScheduleActivityEnv(t, true)
	ctx := s.Context()
	taskQueue := testcore.RandomizeStr("caller-tq")

	run, err := env.SdkClient().ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue}, "caller-workflow")
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.SdkClient().TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "test cleanup") })

	pollResp, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:  "test",
	})
	require.NoError(t, err)

	input := &activityinternalpb.StartActivityExecutionRequest{
		FrontendRequest: &workflowservice.StartActivityExecutionRequest{
			ActivityId:          testcore.RandomizeStr("saa"),
			ActivityType:        &commonpb.ActivityType{Name: "scheduled-activity"},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: taskQueue},
			StartToCloseTimeout: durationpb.New(time.Minute),
		},
		ScheduledById: "forged-schedule-id",
	}
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  commonnexus.SystemEndpoint,
					Service:   activity.InternalNexusService.ServiceName,
					Operation: activity.InternalNexusService.StartActivityExecution.Name(),
					Input:     payloads.MustEncodeSingle(input),
				},
			},
		}},
	})
	require.ErrorContains(t, err, "can't be called from a workflow")
}
