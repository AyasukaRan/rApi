package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withSystemTaskRegistry swaps the package registry for the given handlers for
// the duration of a test and restores the original registry afterward.
func withSystemTaskRegistry(t *testing.T, handlers ...SystemTaskHandler) {
	t.Helper()
	systemTaskHandlersMu.Lock()
	saved := systemTaskHandlers
	systemTaskHandlers = map[string]SystemTaskHandler{}
	for _, h := range handlers {
		systemTaskHandlers[h.Type()] = h
	}
	systemTaskHandlersMu.Unlock()
	t.Cleanup(func() {
		systemTaskHandlersMu.Lock()
		systemTaskHandlers = saved
		systemTaskHandlersMu.Unlock()
	})
}

type stubScheduledHandler struct {
	taskType string
	enabled  bool
	interval time.Duration
	onRun    func(ctx context.Context, task *model.SystemTask, runnerID string)
}

type stubSystemTaskRunResult struct {
	taskID   string
	taskType string
	err      error
}

func (h *stubScheduledHandler) Type() string { return h.taskType }

func (h *stubScheduledHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	if h.onRun != nil {
		h.onRun(ctx, task, runnerID)
	}
}

func (h *stubScheduledHandler) Enabled() bool           { return h.enabled }
func (h *stubScheduledHandler) Interval() time.Duration { return h.interval }
func (h *stubScheduledHandler) NewPayload() any         { return nil }

func countSystemTasks(t *testing.T, taskType string) int64 {
	t.Helper()
	var count int64
	require.NoError(t, model.DB.Model(&model.SystemTask{}).Where("type = ?", taskType).Count(&count).Error)
	return count
}

func TestSystemTaskSchedulerCreatesWhenDueAndDedups(t *testing.T) {
	truncate(t)

	handler := &stubScheduledHandler{taskType: "test_scheduled", enabled: true, interval: time.Minute}
	withSystemTaskRegistry(t, handler)

	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))

	// An active (pending) row already exists, so a second pass must not create
	// another row.
	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))

	// Finish the run; with a fresh updated_at the next run is not due yet.
	latest, err := model.GetLatestSystemTask(handler.taskType)
	require.NoError(t, err)
	require.NotNil(t, latest)
	_, claimed, err := model.ClaimSystemTask(latest.ID, handler.taskType, "runner-a", common.GetTimestamp()+60)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, model.FinishSystemTask(latest.TaskID, "runner-a", model.SystemTaskStatusSucceeded, nil, ""))

	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))

	// Backdate the finished row beyond the interval -> the job becomes due again.
	require.NoError(t, model.DB.Model(&model.SystemTask{}).
		Where("task_id = ?", latest.TaskID).
		Update("updated_at", common.GetTimestamp()-120).Error)

	runSystemTaskScheduler()
	require.Equal(t, int64(2), countSystemTasks(t, handler.taskType))
}

type activityScheduledHandler struct {
	stubScheduledHandler
	due bool
	err error
}

func (h *activityScheduledHandler) ShouldSchedule(time.Time, *model.SystemTask) (bool, error) {
	return h.due, h.err
}

func TestSystemTaskSchedulerUsesActivityDeadlineAndDedups(t *testing.T) {
	truncate(t)
	handler := &activityScheduledHandler{stubScheduledHandler: stubScheduledHandler{taskType: "test_idle_activity", enabled: true, interval: time.Hour}}
	withSystemTaskRegistry(t, handler)
	runSystemTaskScheduler()
	require.Zero(t, countSystemTasks(t, handler.taskType), "recent request activity postpones initial probing")
	handler.due, handler.err = true, errors.New("activity unavailable")
	runSystemTaskScheduler()
	require.Zero(t, countSystemTasks(t, handler.taskType), "an unreadable activity deadline must not cause probes")
	handler.err = nil
	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))
	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType), "pending task still deduplicates activity deadlines")
	latest, err := model.GetLatestSystemTask(handler.taskType)
	require.NoError(t, err)
	_, claimed, err := model.ClaimSystemTask(latest.ID, handler.taskType, "idle-runner", common.GetTimestamp()+60)
	require.NoError(t, err)
	require.True(t, claimed)
	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType), "running task retains its lease")
	require.NoError(t, model.FinishSystemTask(latest.TaskID, "idle-runner", model.SystemTaskStatusSucceeded, nil, ""))
	handler.due = false
	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))
	handler.due = true
	runSystemTaskScheduler()
	require.Equal(t, int64(2), countSystemTasks(t, handler.taskType), "another model's idle deadline can precede the last task plus a full interval")
}

func TestSystemTaskSchedulerSkipsDisabled(t *testing.T) {
	truncate(t)

	handler := &stubScheduledHandler{taskType: "test_disabled", enabled: false, interval: time.Minute}
	withSystemTaskRegistry(t, handler)

	runSystemTaskScheduler()
	assert.Equal(t, int64(0), countSystemTasks(t, handler.taskType))
}

func TestSystemTaskClaimPassDispatchesByType(t *testing.T) {
	truncate(t)

	ran := make(chan stubSystemTaskRunResult, 1)
	handler := &stubScheduledHandler{
		taskType: "test_dispatch",
		enabled:  true,
		interval: time.Minute,
		onRun: func(_ context.Context, task *model.SystemTask, runnerID string) {
			ran <- stubSystemTaskRunResult{
				taskType: task.Type,
				err:      model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, ""),
			}
		},
	}
	withSystemTaskRegistry(t, handler)

	_, err := model.CreateSystemTask(handler.taskType, nil, nil)
	require.NoError(t, err)

	runSystemTaskClaimPass(context.Background(), "runner-dispatch", &sync.WaitGroup{})

	select {
	case got := <-ran:
		require.NoError(t, got.err)
		assert.Equal(t, handler.taskType, got.taskType)
	case <-time.After(2 * time.Second):
		t.Fatal("claimed task was not dispatched to its handler")
	}

	require.Eventually(t, func() bool {
		latest, err := model.GetLatestSystemTask(handler.taskType)
		return err == nil && latest != nil && latest.Status == model.SystemTaskStatusSucceeded
	}, 2*time.Second, 20*time.Millisecond)

	t.Run("satellite_recovers_without_enabling_primary_jobs", func(t *testing.T) {
		t.Setenv("SATELLITE_ROLE", "satellite")
		recovery := *handler
		recovery.taskType = model.SystemTaskTypeChannelTest
		blocked := &stubScheduledHandler{taskType: model.SystemTaskTypeChannelBalance, enabled: true, interval: time.Minute}
		withSystemTaskRegistry(t, &recovery, blocked)
		runSystemTaskScheduler()
		require.EqualValues(t, 1, countSystemTasks(t, recovery.taskType), "recovery must reach the satellite scheduler")
		require.Zero(t, countSystemTasks(t, blocked.taskType), "primary-only jobs remain unscheduled")
		_, err := model.CreateSystemTask(blocked.taskType, nil, nil)
		require.NoError(t, err)
		runSystemTaskClaimPass(context.Background(), "satellite-recovery", &sync.WaitGroup{})
		select {
		case got := <-ran:
			require.NoError(t, got.err)
			assert.Equal(t, recovery.taskType, got.taskType)
		case <-time.After(2 * time.Second):
			t.Fatal("satellite did not execute the recovery task")
		}
		pending, err := model.GetLatestSystemTask(blocked.taskType)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, model.SystemTaskStatusPending, pending.Status, "pre-existing primary work must not run on a satellite")
	})
}

func TestSystemTaskClaimPassDispatchesEarliestPendingByType(t *testing.T) {
	truncate(t)

	ran := make(chan stubSystemTaskRunResult, 2)
	handlerA := &stubScheduledHandler{
		taskType: "test_dispatch_a",
		enabled:  true,
		interval: time.Minute,
		onRun: func(_ context.Context, task *model.SystemTask, runnerID string) {
			ran <- stubSystemTaskRunResult{
				taskID: task.TaskID,
				err:    model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, ""),
			}
		},
	}
	handlerB := &stubScheduledHandler{
		taskType: "test_dispatch_b",
		enabled:  true,
		interval: time.Minute,
		onRun: func(_ context.Context, task *model.SystemTask, runnerID string) {
			ran <- stubSystemTaskRunResult{
				taskID: task.TaskID,
				err:    model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, ""),
			}
		},
	}
	withSystemTaskRegistry(t, handlerA, handlerB)

	firstA, err := model.CreateSystemTask(handlerA.taskType, nil, nil)
	require.NoError(t, err)
	secondTaskID, err := model.GenerateSystemTaskID()
	require.NoError(t, err)
	secondA := &model.SystemTask{
		TaskID: secondTaskID,
		Type:   handlerA.taskType,
		Status: model.SystemTaskStatusPending,
	}
	require.NoError(t, model.DB.Create(secondA).Error)
	firstB, err := model.CreateSystemTask(handlerB.taskType, nil, nil)
	require.NoError(t, err)

	runSystemTaskClaimPass(context.Background(), "runner-dispatch", &sync.WaitGroup{})

	got := map[string]bool{}
	for range 2 {
		select {
		case result := <-ran:
			require.NoError(t, result.err)
			got[result.taskID] = true
		case <-time.After(2 * time.Second):
			t.Fatal("claimed tasks were not dispatched to their handlers")
		}
	}

	assert.True(t, got[firstA.TaskID])
	assert.True(t, got[firstB.TaskID])
	assert.False(t, got[secondA.TaskID])

	require.Eventually(t, func() bool {
		reloaded, err := model.GetSystemTaskByTaskID(secondA.TaskID)
		return err == nil && reloaded != nil && reloaded.Status == model.SystemTaskStatusPending
	}, 2*time.Second, 20*time.Millisecond)
}

func TestSystemTaskRunnerCancellationWaitsForClaimedFinancialWork(t *testing.T) {
	truncate(t)
	t.Setenv("SATELLITE_ROLE", "primary")
	previousMaster, previousBatch := common.IsMasterNode, common.BatchUpdateEnabled
	common.IsMasterNode, common.BatchUpdateEnabled = true, false
	t.Cleanup(func() { common.IsMasterNode, common.BatchUpdateEnabled = previousMaster, previousBatch })
	user := model.User{Username: "task-drain-" + common.GetUUID(), AffCode: common.GetRandomString(12), Quota: 90, Status: common.UserStatusEnabled}
	require.NoError(t, model.DB.Create(&user).Error)
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	financialResult := make(chan error, 1)
	handler := &stubScheduledHandler{
		taskType: "test_financial_drain",
		onRun: func(ctx context.Context, task *model.SystemTask, runnerID string) {
			close(entered)
			<-ctx.Done()
			close(canceled)
			<-release
			if err := model.IncreaseUserQuota(user.Id, 10, true); err != nil {
				financialResult <- err
				return
			}
			financialResult <- model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, "")
		},
	}
	withSystemTaskRegistry(t, handler)
	task, err := model.CreateSystemTask(handler.taskType, nil, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var runnerErr error
	go func() {
		runnerErr = RunSystemTaskRunner(ctx)
		close(done)
	}()
	var unblock sync.Once
	t.Cleanup(func() {
		cancel()
		unblock.Do(func() { close(release) })
		<-done
	})
	<-entered
	cancel()
	<-canceled
	select {
	case <-done:
		t.Fatal("canceled runner returned while claimed financial work remained blocked")
	default:
	}
	claimed, err := model.GetSystemTaskByTaskID(task.TaskID)
	require.NoError(t, err)
	assert.Equal(t, model.SystemTaskStatusRunning, claimed.Status)
	require.NoError(t, model.DB.First(&user, user.Id).Error)
	assert.Equal(t, 90, user.Quota)
	unblock.Do(func() { close(release) })
	<-done
	require.NoError(t, runnerErr)
	require.NoError(t, <-financialResult)
	finished, err := model.GetSystemTaskByTaskID(task.TaskID)
	require.NoError(t, err)
	assert.Equal(t, model.SystemTaskStatusSucceeded, finished.Status)
	require.NoError(t, model.DB.First(&user, user.Id).Error)
	assert.Equal(t, 100, user.Quota, "runner completion must include its claimed financial write")
}

func TestEnqueueSystemTaskReportsCreatedAndExistingActive(t *testing.T) {
	truncate(t)

	first, created, err := EnqueueSystemTask("test_enqueue", map[string]bool{"manual": true})
	require.NoError(t, err)
	require.True(t, created)
	require.NotNil(t, first)

	existing, created, err := EnqueueSystemTask("test_enqueue", nil)
	require.NoError(t, err)
	require.False(t, created)
	require.NotNil(t, existing)
	assert.Equal(t, first.TaskID, existing.TaskID)

	_, claimed, err := model.ClaimSystemTask(first.ID, first.Type, "runner-a", common.GetTimestamp()+60)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, model.FinishSystemTask(first.TaskID, "runner-a", model.SystemTaskStatusSucceeded, nil, ""))

	second, created, err := EnqueueSystemTask("test_enqueue", nil)
	require.NoError(t, err)
	require.True(t, created)
	require.NotNil(t, second)
	assert.NotEqual(t, first.TaskID, second.TaskID)
}
