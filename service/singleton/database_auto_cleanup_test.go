package singleton

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/nezhahq/nezha/model"
	"github.com/nezhahq/nezha/pkg/backup"
)

func setupAutoCleanupConfig(t *testing.T, initialYAML string) string {
	t.Helper()
	originalConf := Conf
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	if initialYAML != "" {
		require.NoError(t, os.WriteFile(cfgPath, []byte(initialYAML), 0o600))
	}
	cfg := &model.Config{}
	require.NoError(t, cfg.Read(cfgPath, nil))
	Conf = &ConfigClass{Config: cfg}
	t.Cleanup(func() { Conf = originalConf })
	return cfgPath
}

func TestAutoHistoryCleanupDisabledDoesNothing(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\n")
	f := seedHistory(t, time.Now(), 50)
	total := int64(f.kept + f.deleted)

	u, err := GetDatabaseUsage(context.Background(), 7)
	require.NoError(t, err)
	require.Zero(t, u.AutoRetentionDays)

	RunAutoHistoryCleanup()

	require.Equal(t, total, historyRowCount(t))
	requireNoHistoryJob(t)
}

func TestAutoHistoryCleanupOutOfRangeConfigTreatedAsDisabled(t *testing.T) {
	for _, raw := range []string{"-5", "1", "6", "3651"} {
		t.Run(raw, func(t *testing.T) {
			newHistoryCleanupTestDB(t)
			setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: "+raw+"\n")
			f := seedHistory(t, time.Now(), 10)
			total := int64(f.kept + f.deleted)

			require.Zero(t, Conf.AutoHistoryRetentionDays())
			RunAutoHistoryCleanup()
			require.Equal(t, total, historyRowCount(t))
			requireNoHistoryJob(t)
		})
	}
}

func TestAutoHistoryCleanupDeletesByRetentionRulesWithoutVacuum(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	f := seedHistory(t, time.Now(), 2*historyCleanupBatchSize+10)
	vacuums := countVacuums(t)

	u, err := GetDatabaseUsage(context.Background(), 7)
	require.NoError(t, err)
	require.Equal(t, 7, u.AutoRetentionDays)

	RunAutoHistoryCleanup()

	require.Zero(t, vacuums.Load(), "automatic cleanup must not run full VACUUM")
	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, job.State, job.Error)
	require.Equal(t, model.HistoryCleanupTriggerAuto, job.Trigger)
	require.False(t, job.CompactOnly)
	require.False(t, job.Vacuum)
	require.Equal(t, model.HistoryVacuumModeNone, job.VacuumMode)
	require.Equal(t, model.HistoryVacuumNotRequested, job.VacuumSkipped)
	require.Equal(t, 7, job.RetentionDays)
	require.Equal(t, int64(f.deleted), job.DeletedRows)
	require.NotEmpty(t, job.StartedAt)
	require.NotEmpty(t, job.FinishedAt)

	var left []model.ServiceHistory
	require.NoError(t, DB.Order("created_at").Find(&left).Error)
	require.Len(t, left, f.kept)
	now := time.Now()
	for _, row := range left {
		require.NotEqual(t, uint64(999), row.ServiceID)
		if row.ServerID == 0 {
			require.True(t, row.CreatedAt.After(now.AddDate(0, 0, -30)), row.CreatedAt)
		} else {
			require.True(t, row.CreatedAt.After(now.AddDate(0, 0, -7)), row.CreatedAt)
		}
	}
}

// A run whose lock stays held past scheduledJobLockWait does not vanish: it
// shows as waiting meanwhile, then as skipped with its reason and time,
// deletes nothing and leaves the lock to its holder.
func TestAutoHistoryCleanupReportsSkipWhenLockStaysHeld(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	f := seedHistory(t, time.Now(), 20)
	total := int64(f.kept + f.deleted)

	scheduledJobLockWait = 300 * time.Millisecond
	dbMaintenanceMu.Lock()
	started := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunAutoHistoryCleanup()
	}()
	requireAutoJobWaiting(t)
	waiting := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupTriggerAuto, waiting.Trigger)
	require.Equal(t, 7, waiting.RetentionDays)
	require.NotEmpty(t, waiting.StartedAt)
	require.Empty(t, waiting.FinishedAt)
	require.Empty(t, waiting.SkipReason)
	<-done
	require.GreaterOrEqual(t, time.Since(started), scheduledJobLockWait, "gave up before the wait was over")
	// The holder still owns the lock: the skipped run neither took nor
	// released it.
	require.False(t, dbMaintenanceMu.TryLock())
	dbMaintenanceMu.Unlock()
	require.True(t, dbMaintenanceMu.TryLock(), "the skipped run left the lock held")
	dbMaintenanceMu.Unlock()
	require.False(t, autoHistoryCleanupActive.Load())

	require.Equal(t, total, historyRowCount(t))
	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSkipped, job.State)
	require.Equal(t, model.HistoryCleanupSkipDatabaseBusy, job.SkipReason)
	require.Equal(t, model.HistoryCleanupTriggerAuto, job.Trigger)
	require.Equal(t, 7, job.RetentionDays)
	require.Zero(t, job.DeletedRows)
	require.Empty(t, job.Error)
	require.Equal(t, waiting.StartedAt, job.StartedAt)
	require.NotEmpty(t, job.FinishedAt)
	require.Equal(t, model.HistoryCleanupIdle, currentHistoryJob().State, "the manual slot is left alone")

	// The API reports the skip with a stable reason.
	raw, err := json.Marshal(job)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	require.Equal(t, "skipped", out["state"])
	require.Equal(t, "database_busy", out["skip_reason"])

	// The next run that gets the lock replaces the skip with its result.
	RunAutoHistoryCleanup()
	next := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, next.State, next.Error)
	require.Empty(t, next.SkipReason)
	require.EqualValues(t, f.deleted, next.DeletedRows)
}

// A backup scheduled at the time of the automatic cleanup takes the shared
// lock for its snapshot. The cleanup waits for it, showing as waiting, and
// then runs, instead of skipping the day.
func TestAutoHistoryCleanupWaitsForBackupSnapshot(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	scheduledJobLockWait = 10 * time.Second
	f := seedHistory(t, time.Now(), 20)

	// The backup manager takes the shared lock through its options, as its
	// snapshot does.
	lock := backupOptions("config.yaml", testDBPath(t)).DatabaseLock
	require.True(t, lock.TryLock())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunAutoHistoryCleanup()
	}()
	requireAutoJobWaiting(t)
	select {
	case <-done:
		t.Fatal("the cleanup did not wait for the snapshot")
	default:
	}
	require.EqualValues(t, f.kept+f.deleted, historyRowCount(t), "deleted while waiting")
	lock.Unlock()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the cleanup did not run after the snapshot released the lock")
	}
	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, job.State, job.Error)
	require.EqualValues(t, f.deleted, job.DeletedRows)
	require.EqualValues(t, f.kept, historyRowCount(t))
}

// requireAutoJobWaiting waits until the automatic cleanup has published that
// it waits for the lock.
func requireAutoJobWaiting(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		return currentAutoHistoryJob().State == model.HistoryCleanupWaiting
	}, 5*time.Second, time.Millisecond)
}

// A lock released after the deadline, while the waiting run is still asleep,
// does not start the run late: it is skipped like one whose lock never came
// free, and the lock stays free.
func TestAutoHistoryCleanupSkipsWhenLockFreesOnlyAfterTheDeadline(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	f := seedHistory(t, time.Now(), 20)
	scheduledJobLockWait, scheduledJobLockPoll = 50*time.Millisecond, 50*time.Millisecond

	dbMaintenanceMu.Lock()
	released := false
	scheduledJobSleep = func(d time.Duration) {
		time.Sleep(d)
		// The holder lets go once the wait is over, before the waiting
		// run wakes up and looks at the lock again.
		time.Sleep(10 * time.Millisecond)
		if !released {
			released = true
			dbMaintenanceMu.Unlock()
		}
	}
	RunAutoHistoryCleanup()

	require.True(t, released)
	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSkipped, job.State)
	require.Equal(t, model.HistoryCleanupSkipDatabaseBusy, job.SkipReason)
	require.EqualValues(t, f.kept+f.deleted, historyRowCount(t))
	require.True(t, dbMaintenanceMu.TryLock(), "the skipped run kept the lock")
	dbMaintenanceMu.Unlock()
}

// The retention saved while a run waits for the lock is the one the run
// uses: the saved setting is in effect at once, and a run keeping the
// earlier days could delete more than the administrator now keeps.
func TestAutoHistoryCleanupUsesRetentionSavedWhileWaiting(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 30\n")
	f := seedHistory(t, time.Now(), 20)

	dbMaintenanceMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunAutoHistoryCleanup()
	}()
	requireAutoJobWaiting(t)
	require.Equal(t, 30, currentAutoHistoryJob().RetentionDays)
	Conf.SetAutoHistoryRetentionDays(7)
	dbMaintenanceMu.Unlock()
	<-done

	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, job.State, job.Error)
	require.Equal(t, 7, job.RetentionDays)
	require.EqualValues(t, f.deleted, job.DeletedRows, "deleted by the 7 days saved during the wait")
	require.EqualValues(t, f.kept, historyRowCount(t))
}

// A run fired while the previous automatic cleanup still waits for the lock
// (an operator schedule shorter than the wait) returns at once instead of
// queueing behind it; the waiting run does the work.
func TestAutoHistoryCleanupDoesNotQueueBehindWaitingRun(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	scheduledJobLockWait = 10 * time.Second
	f := seedHistory(t, time.Now(), 20)

	dbMaintenanceMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunAutoHistoryCleanup()
	}()
	requireAutoJobWaiting(t)
	started := time.Now()
	RunAutoHistoryCleanup()
	require.Less(t, time.Since(started), time.Second, "the second run queued behind the first")
	require.Equal(t, model.HistoryCleanupWaiting, currentAutoHistoryJob().State)
	dbMaintenanceMu.Unlock()

	<-done
	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, job.State, job.Error)
	require.EqualValues(t, f.deleted, job.DeletedRows)
	require.False(t, autoHistoryCleanupActive.Load())
}

// Turning the cleanup off while it waits for the lock ends the run without
// a result: the waiting job gives way to the one shown before.
func TestAutoHistoryCleanupDisabledWhileWaiting(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	f := seedHistory(t, time.Now(), 20)

	dbMaintenanceMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunAutoHistoryCleanup()
	}()
	requireAutoJobWaiting(t)
	Conf.SetAutoHistoryRetentionDays(0)
	<-done
	dbMaintenanceMu.Unlock()

	require.Equal(t, int64(f.kept+f.deleted), historyRowCount(t))
	requireNoHistoryJob(t)
}

// A run that waited and then has nothing to do puts the last result back
// instead of leaving a waiting job behind.
func TestAutoHistoryCleanupWaitWithoutWorkKeepsLastResult(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	seedHistory(t, time.Now(), 20)
	RunAutoHistoryCleanup()
	last := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, last.State, last.Error)

	dbMaintenanceMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunAutoHistoryCleanup()
	}()
	requireAutoJobWaiting(t)
	Conf.SetAutoHistoryRetentionDays(0)
	<-done
	dbMaintenanceMu.Unlock()
	require.Equal(t, last, currentAutoHistoryJob())
	require.Equal(t, model.HistoryCleanupIdle, currentHistoryJob().State, "the manual slot is left alone")
}

func TestAutoHistoryCleanupStopsMidRunWhenDisabled(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	// Seed enough rows for 4 batches so disabling after batch 1 leaves rows behind.
	f := seedHistory(t, time.Now(), 4*historyCleanupBatchSize)
	total := int64(f.kept + f.deleted)
	historyCleanupPause = 50 * time.Millisecond

	done := make(chan struct{})
	go func() {
		defer close(done)
		RunAutoHistoryCleanup()
	}()

	require.Eventually(t, func() bool {
		j := currentAutoHistoryJob()
		return j.State == model.HistoryCleanupDeleting && j.DeletedRows >= historyCleanupBatchSize
	}, 10*time.Second, 2*time.Millisecond)

	// Disable while the cleanup is between batches.
	days, err := SetAutoHistoryRetentionDays(0)
	require.NoError(t, err)
	require.Zero(t, days)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("automatic cleanup did not stop after being disabled")
	}

	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, job.State)
	require.Equal(t, model.HistoryCleanupTriggerAuto, job.Trigger)
	require.GreaterOrEqual(t, job.DeletedRows, int64(historyCleanupBatchSize))
	require.Less(t, job.DeletedRows, int64(f.deleted))
	require.Greater(t, historyRowCount(t), int64(f.kept))
	require.Equal(t, total-job.DeletedRows, historyRowCount(t))
}

func TestAutoHistoryCleanupSkipsWhenHistoryUnavailable(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 30\n")
	require.NoError(t, DB.Migrator().DropTable(&model.ServiceHistory{}))

	RunAutoHistoryCleanup()
	requireNoHistoryJob(t)

	_, err := SetAutoHistoryRetentionDays(30)
	require.ErrorIs(t, err, ErrServiceHistoryUnavailable)
}

func TestSetAutoHistoryRetentionDaysPersistsAndValidates(t *testing.T) {
	newHistoryCleanupTestDB(t)
	cfgPath := setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\n")
	f := seedHistory(t, time.Now(), 20)
	total := int64(f.kept + f.deleted)

	for _, bad := range []int{-10, -1, 1, 6, 3651} {
		_, err := SetAutoHistoryRetentionDays(bad)
		require.ErrorIs(t, err, ErrInvalidAutoRetentionDays, bad)
	}
	require.Zero(t, Conf.AutoHistoryRetentionDays())

	days, err := SetAutoHistoryRetentionDays(30)
	require.NoError(t, err)
	require.Equal(t, 30, days)
	require.Equal(t, 30, Conf.AutoHistoryRetentionDays())
	// Changing retention does not run cleanup immediately.
	require.Equal(t, total, historyRowCount(t))
	requireNoHistoryJob(t)

	// Reload from disk to confirm persistence.
	reloaded := &model.Config{}
	require.NoError(t, reloaded.Read(cfgPath, nil))
	require.Equal(t, 30, reloaded.AutoHistoryRetentionDays())

	// Disable and verify reload sees 0.
	days, err = SetAutoHistoryRetentionDays(0)
	require.NoError(t, err)
	require.Zero(t, days)
	reloaded = &model.Config{}
	require.NoError(t, reloaded.Read(cfgPath, nil))
	require.Zero(t, reloaded.AutoHistoryRetentionDays())
}

// A retention change is only visible to the automatic cleanup, and only
// written by other config saves, after its own save has succeeded: while the
// save blocks, a scheduled run deletes nothing and a concurrent ordinary save
// writes the previous policy; after the save fails, a reload still loads the
// previous policy.
func TestAutoHistoryCleanupIgnoresUnsavedRetention(t *testing.T) {
	newHistoryCleanupTestDB(t)
	cfgPath := setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\n")
	f := seedHistory(t, time.Now(), 50)
	total := int64(f.kept + f.deleted)
	require.Positive(t, f.deleted)
	reload := func() int {
		t.Helper()
		reloaded := &model.Config{}
		require.NoError(t, reloaded.Read(cfgPath, nil))
		return reloaded.AutoHistoryRetentionDays()
	}

	saving := make(chan struct{})
	release := make(chan struct{})
	saveErr := errors.New("disk full")
	commitErr := make(chan error, 1)
	// require must not run outside the test goroutine: record the value and
	// check it there.
	var persistedDays int
	go func() {
		commitErr <- Conf.CommitAutoHistoryRetention(7, func(days int) error {
			persistedDays = days
			close(saving)
			<-release
			return saveErr
		})
	}()
	<-saving
	require.Equal(t, 7, persistedDays)

	// The scheduled run fires while the save is still in progress.
	require.Zero(t, Conf.AutoHistoryRetentionDays())
	RunAutoHistoryCleanup()
	require.Equal(t, total, historyRowCount(t))
	requireNoHistoryJob(t)
	u, err := GetDatabaseUsage(context.Background(), 0)
	require.NoError(t, err)
	require.Zero(t, u.AutoRetentionDays)

	// An ordinary settings save succeeds meanwhile without the candidate.
	require.NoError(t, Conf.Save())
	require.Zero(t, reload())

	close(release)
	require.ErrorIs(t, <-commitErr, saveErr)

	// Right after the failure a restart loads the previous policy, and the
	// running dashboard keeps it.
	require.Zero(t, reload())
	require.Zero(t, Conf.AutoHistoryRetentionDays())
	RunAutoHistoryCleanup()
	require.Equal(t, total, historyRowCount(t))
	requireNoHistoryJob(t)
	require.NoError(t, Conf.Save())
	require.Zero(t, reload())

	// A successful save publishes the policy to the next run and to later saves.
	require.NoError(t, Conf.CommitAutoHistoryRetention(7, Conf.Config.SaveAutoHistoryRetentionDays))
	require.Equal(t, 7, reload())
	require.NoError(t, Conf.Save())
	require.Equal(t, 7, reload())
	RunAutoHistoryCleanup()
	require.Equal(t, int64(f.kept), historyRowCount(t))
}

func TestRegisterAutoHistoryCleanupCron(t *testing.T) {
	newHistoryCleanupTestDB(t)
	require.NoError(t, DB.AutoMigrate(&model.Cron{}))
	origCron, origLoc := CronShared, Loc
	Loc = time.UTC
	t.Cleanup(func() {
		CronShared, Loc = origCron, origLoc
	})
	ref := time.Date(2026, 1, 2, 10, 20, 30, 0, time.UTC)
	// nextRun registers the cleanup on a new scheduler with the variable set
	// to spec, checks that exactly one job was added, and returns its next
	// run after ref.
	nextRun := func(spec string) time.Time {
		t.Helper()
		CronShared = NewCronClass()
		t.Cleanup(CronShared.Close)
		t.Setenv(EnvAutoHistoryCleanupCron, spec)
		require.NoError(t, RegisterAutoHistoryCleanupCron())
		entries := CronShared.Entries()
		require.Len(t, entries, 1, spec)
		return entries[0].Schedule.Next(ref)
	}
	defaultNext := time.Date(2026, 1, 3, 3, 15, 0, 0, time.UTC)

	require.Equal(t, defaultNext, nextRun(""), "the default runs daily at 03:15")
	require.Equal(t, ref.Add(time.Hour), nextRun("@every 1h"), "a valid override replaces the default")
	// Invalid override falls back to the default schedule without failing startup.
	require.Equal(t, defaultNext, nextRun("not-a-valid-cron"))
}

// The default cleanup does not start together with the default backup, whose
// snapshot holds the maintenance lock: it comes after it the same night.
func TestAutoHistoryCleanupDefaultFollowsDefaultBackup(t *testing.T) {
	parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	cleanup, err := parser.Parse(DefaultAutoHistoryCleanupCron)
	require.NoError(t, err)
	backupSchedule, err := parser.Parse(backup.DefaultCron)
	require.NoError(t, err)
	ref := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	backupAt, cleanupAt := backupSchedule.Next(ref), cleanup.Next(ref)
	require.True(t, cleanupAt.After(backupAt), "cleanup %s, backup %s", cleanupAt, backupAt)
	require.Less(t, cleanupAt.Sub(backupAt), time.Hour)
}

// An incremental database reports incremental_vacuum=true, recommends online
// (incremental) reclamation with 0 blocking seconds and 0 required temp space,
// and performs online cleanup/compaction via incremental_vacuum without a full VACUUM.
func TestIncrementalDBEstimateAndOnlineCleanup(t *testing.T) {
	newHistoryCleanupTestDB(t)
	require.NoError(t, vacuumToIncremental(context.Background()))
	require.EqualValues(t, autoVacuumIncremental, stats(t).autoVacuum)

	f := seedHistory(t, time.Now(), 2*historyCleanupBatchSize+200)
	incrementalVacuumPause = 0
	t.Cleanup(func() { incrementalVacuumPause = 50 * time.Millisecond })

	// Inflate the full-VACUUM rate so a non-incremental DB would strongly
	// recommend restart, and set tiny free disk space so a full VACUUM would be blocked.
	origRate := vacuumSecondsPerGiB
	vacuumSecondsPerGiB = 1e6
	t.Cleanup(func() { vacuumSecondsPerGiB = origRate })
	diskFreeFunc = func(string) (int64, error) { return 1, nil }
	withRestart(t, true)
	vacuums := countVacuums(t)

	u, err := GetDatabaseUsage(context.Background(), 7)
	require.NoError(t, err)
	require.True(t, u.IncrementalVacuum)
	require.False(t, u.VacuumRecommended)
	require.NotNil(t, u.Estimate)
	require.Zero(t, u.Estimate.VacuumRequiredSize)
	require.Zero(t, u.Estimate.OnlineVacuumSeconds)
	require.Greater(t, u.Estimate.RestartDowntimeSeconds, restartStartupAllowanceSeconds)
	require.Equal(t, model.HistoryVacuumModeOnline, u.Estimate.RecommendedVacuumMode)
	require.Equal(t, model.HistoryVacuumReasonIncremental, u.Estimate.RecommendationReason)

	beforeSize := u.DBSize
	job, err := StartHistoryCleanup(7, model.HistoryVacuumModeOnline)
	require.NoError(t, err)
	require.Equal(t, model.HistoryCleanupTriggerManual, job.Trigger)

	job = waitHistoryCleanup(t)
	require.Equal(t, model.HistoryCleanupSucceeded, job.State, job.Error)
	require.Equal(t, model.HistoryCleanupTriggerManual, job.Trigger)
	require.Equal(t, int64(f.deleted), job.DeletedRows)
	require.Empty(t, job.VacuumSkipped)
	require.Positive(t, job.FreedSize)
	require.Zero(t, vacuums.Load(), "incremental DB online cleanup must not run full VACUUM")

	after := stats(t)
	require.Zero(t, after.freePages)
	require.Less(t, after.size(), beforeSize)
	require.EqualValues(t, autoVacuumIncremental, after.autoVacuum)

	// Online compaction alone on an incremental DB also uses incremental_vacuum.
	var extraFree atomic.Int64
	require.NoError(t, DB.Exec("CREATE TABLE filler (id INTEGER PRIMARY KEY, data TEXT)").Error)
	for i := 0; i < 1500; i++ {
		require.NoError(t, DB.Exec("INSERT INTO filler (data) VALUES (?)", "0123456789abcdef0123456789abcdef0123456789abcdef").Error)
	}
	require.NoError(t, DB.Exec("DROP TABLE filler").Error)
	extraFree.Store(stats(t).freePages)
	require.Positive(t, extraFree.Load())

	compactJob, err := StartDatabaseCompaction(model.HistoryVacuumModeOnline)
	require.NoError(t, err)
	require.Equal(t, model.HistoryCleanupTriggerManual, compactJob.Trigger)
	compactJob = waitHistoryCleanup(t)
	require.Equal(t, model.HistoryCleanupSucceeded, compactJob.State, compactJob.Error)
	require.True(t, compactJob.CompactOnly)
	require.Empty(t, compactJob.VacuumSkipped)
	require.Zero(t, vacuums.Load(), "incremental DB online compaction must not run full VACUUM")
	require.Zero(t, stats(t).freePages)
}

// A cleanup that compacts while restarting is refused before it deletes
// anything when the disk lacks db_size + size_after (what the client computes
// from GET /database/usage) for the full VACUUM on restart, also on an
// incremental database whose estimate reports vacuum_required_size 0 for
// online reclamation. Online reclamation stays available with the same disk.
func TestRestartCleanupChecksFullVacuumSpaceBeforeDeleting(t *testing.T) {
	for _, incremental := range []bool{true, false} {
		name := "full"
		if incremental {
			name = "incremental"
		}
		t.Run(name, func(t *testing.T) {
			newHistoryCleanupTestDB(t)
			if incremental {
				require.NoError(t, vacuumToIncremental(context.Background()))
				incrementalVacuumPause = 0
				t.Cleanup(func() { incrementalVacuumPause = 50 * time.Millisecond })
			}
			f := seedHistory(t, time.Now(), 2*historyCleanupBatchSize+200)
			total := int64(f.kept + f.deleted)
			restarts := withRestart(t, true)
			path := testDBPath(t)

			u, err := GetDatabaseUsage(context.Background(), 7)
			require.NoError(t, err)
			require.NotNil(t, u.Estimate)
			require.Equal(t, incremental, u.IncrementalVacuum)
			required := u.DBSize + u.Estimate.SizeAfter
			if incremental {
				require.Zero(t, u.Estimate.VacuumRequiredSize)
			} else {
				require.Equal(t, required, u.Estimate.VacuumRequiredSize)
			}

			// One byte short of what the client computes: refused, nothing deleted.
			diskFreeFunc = func(string) (int64, error) { return required - 1, nil }
			_, err = StartHistoryCleanup(7, model.HistoryVacuumModeRestart)
			require.ErrorIs(t, err, ErrRestartVacuumInsufficientDisk)
			require.Equal(t, total, historyRowCount(t))
			require.Equal(t, model.HistoryCleanupIdle, currentHistoryJob().State)
			require.Zero(t, restarts.Load())
			_, err = os.Stat(vacuumMarkerPath(path, vacuumPendingFile))
			require.ErrorIs(t, err, os.ErrNotExist)
			// The lock is released.
			require.True(t, dbMaintenanceMu.TryLock())
			dbMaintenanceMu.Unlock()

			// Exactly enough: accepted, deletes and schedules the restart.
			diskFreeFunc = func(string) (int64, error) { return required, nil }
			_, err = StartHistoryCleanup(7, model.HistoryVacuumModeRestart)
			require.NoError(t, err)
			require.Eventually(t, func() bool { return restarts.Load() == 1 }, 10*time.Second, 5*time.Millisecond)
			require.Equal(t, int64(f.kept), historyRowCount(t))
			// Simulate the process exit that releases the lock.
			dbMaintenanceMu.Unlock()
			require.NoError(t, os.Remove(vacuumMarkerPath(path, vacuumPendingFile)))
			setHistoryJob(model.HistoryCleanupJob{State: model.HistoryCleanupIdle})

			if !incremental {
				return
			}
			// On an incremental database, online reclamation needs no
			// extra space and stays available on a nearly full disk.
			seedHistory(t, time.Now(), 50)
			diskFreeFunc = func(string) (int64, error) { return 1, nil }
			_, err = StartHistoryCleanup(7, model.HistoryVacuumModeRestart)
			require.ErrorIs(t, err, ErrRestartVacuumInsufficientDisk)
			_, err = StartHistoryCleanup(7, model.HistoryVacuumModeOnline)
			require.NoError(t, err)
			job := waitHistoryCleanup(t)
			require.Equal(t, model.HistoryCleanupSucceeded, job.State, job.Error)
			require.Positive(t, job.DeletedRows)
			require.Empty(t, job.VacuumSkipped)
		})
	}
}

// The automatic cleanup deletes through the same id windows as the manual
// one: it starts at the lowest id, jumps over ids no row has, and reaches
// every row; the windows are bounded by historyCleanupBatchSize ids.
func TestAutoHistoryCleanupWalksIDWindows(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	f := seedHistory(t, time.Now(), 2*historyCleanupBatchSize+10)
	orphan := model.ServiceHistory{ID: 1 << 40, ServiceID: 999, ServerID: 1, CreatedAt: time.Now()}
	require.NoError(t, DB.Create(&orphan).Error)
	var minID int64
	require.NoError(t, DB.Raw("SELECT MIN(id) FROM service_histories").Row().Scan(&minID))

	var starts []int64
	original := historyWindowStarted
	historyWindowStarted = func(lo int64) { starts = append(starts, lo) }
	t.Cleanup(func() { historyWindowStarted = original })

	RunAutoHistoryCleanup()

	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, job.State, job.Error)
	require.Equal(t, model.HistoryCleanupTriggerAuto, job.Trigger)
	require.Equal(t, int64(f.deleted+1), job.DeletedRows)
	require.Equal(t, int64(f.kept), historyRowCount(t))

	require.NotEmpty(t, starts)
	require.Equal(t, minID, starts[0])
	require.Equal(t, int64(1<<40), starts[len(starts)-1], "the gap is jumped, not walked")
	for i := 1; i < len(starts); i++ {
		require.GreaterOrEqual(t, starts[i]-starts[i-1], int64(historyCleanupBatchSize))
	}
	require.LessOrEqual(t, len(starts), 5)
}

// Like the manual cleanup, the automatic one takes the maintenance lock
// before it reads the database: while a VACUUM holds both, it waits for the
// lock and never reads the database meanwhile (which would fail after
// SQLite's busy timeout); when the wait ends it reports the skip without
// having touched the database.
func TestAutoHistoryCleanupLocksBeforeReadingTheDatabase(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	f := seedHistory(t, time.Now(), 20)
	sqlDB, err := DB.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, DB.Exec("PRAGMA busy_timeout = 1000").Error)

	st, err := readDBFileStats(context.Background())
	require.NoError(t, err)
	other, err := gorm.Open(sqlite.Open(st.path), &gorm.Config{})
	require.NoError(t, err)
	otherDB, err := other.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = otherDB.Close() })
	conn, err := otherDB.Conn(context.Background())
	require.NoError(t, err)
	_, err = conn.ExecContext(context.Background(), "BEGIN EXCLUSIVE")
	require.NoError(t, err)

	dbMaintenanceMu.Lock()
	started := time.Now()
	RunAutoHistoryCleanup()
	require.Less(t, time.Since(started), scheduledJobLockWait+500*time.Millisecond, "waited for the database instead of the lock")
	dbMaintenanceMu.Unlock()

	_, err = conn.ExecContext(context.Background(), "ROLLBACK")
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	require.Equal(t, int64(f.kept+f.deleted), historyRowCount(t))
	job := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSkipped, job.State)
	require.Equal(t, model.HistoryCleanupSkipDatabaseBusy, job.SkipReason)
}

// Turning the automatic cleanup off works even when service history is not in
// SQLite: a dashboard that moved to TSDB must be able to clear a retention it
// saved earlier, or the cleanup would resume with it once the table came back.
// Enabling it still needs the history.
func TestSetAutoHistoryRetentionDaysDisablesWithoutHistory(t *testing.T) {
	newHistoryCleanupTestDB(t)
	cfgPath := setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 90\n")
	require.Equal(t, 90, Conf.AutoHistoryRetentionDays())
	require.NoError(t, DB.Migrator().DropTable(&model.ServiceHistory{}))

	_, err := SetAutoHistoryRetentionDays(30)
	require.ErrorIs(t, err, ErrServiceHistoryUnavailable, "enabling needs the history in SQLite")
	require.Equal(t, 90, Conf.AutoHistoryRetentionDays())

	days, err := SetAutoHistoryRetentionDays(0)
	require.NoError(t, err)
	require.Zero(t, days)
	require.Zero(t, Conf.AutoHistoryRetentionDays())
	reloaded := &model.Config{}
	require.NoError(t, reloaded.Read(cfgPath, nil))
	require.Zero(t, reloaded.AutoHistoryRetentionDays(), "the cleared retention must survive a restart")

	// A disabled cleanup does nothing once the table is back.
	require.NoError(t, DB.AutoMigrate(&model.ServiceHistory{}))
	f := seedHistory(t, time.Now(), 20)
	RunAutoHistoryCleanup()
	require.Equal(t, int64(f.kept+f.deleted), historyRowCount(t))
}

// requireNoHistoryJob checks that neither a manual nor an automatic job ran.
func requireNoHistoryJob(t *testing.T) {
	t.Helper()
	require.Equal(t, model.HistoryCleanupIdle, currentHistoryJob().State)
	require.Equal(t, model.HistoryCleanupIdle, currentAutoHistoryJob().State)
}

// The automatic cleanup and the jobs started from the admin page have a
// slot each in GET /database/usage: the daily cleanup no longer replaces the
// result of a manual cleanup or compaction, nor the other way round.
func TestAutoAndManualJobsKeepSeparateResults(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	f := seedHistory(t, time.Now(), 10)

	_, err := StartDatabaseCompaction(model.HistoryVacuumModeOnline)
	require.NoError(t, err)
	compaction := waitHistoryCleanup(t)
	require.Equal(t, model.HistoryCleanupSucceeded, compaction.State, compaction.Error)
	require.True(t, compaction.CompactOnly)

	RunAutoHistoryCleanup()
	u, err := GetDatabaseUsage(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, compaction, u.Job, "the automatic cleanup replaced the manual result")
	require.Equal(t, model.HistoryCleanupSucceeded, u.AutoJob.State, u.AutoJob.Error)
	require.Equal(t, model.HistoryCleanupTriggerAuto, u.AutoJob.Trigger)
	require.EqualValues(t, f.deleted, u.AutoJob.DeletedRows)
	auto := u.AutoJob

	seedHistory(t, time.Now(), 10)
	_, err = StartHistoryCleanup(7, model.HistoryVacuumModeNone)
	require.NoError(t, err)
	cleanup := waitHistoryCleanup(t)
	require.Equal(t, model.HistoryCleanupSucceeded, cleanup.State, cleanup.Error)
	u, err = GetDatabaseUsage(context.Background(), 0)
	require.NoError(t, err)
	require.Equal(t, cleanup, u.Job)
	require.Equal(t, model.HistoryCleanupTriggerManual, u.Job.Trigger)
	require.Equal(t, auto, u.AutoJob, "the manual cleanup replaced the automatic result")

	// Older clients read job only; newer ones also find auto_job.
	raw, err := json.Marshal(u)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &fields))
	require.Contains(t, fields, "job")
	require.Contains(t, fields, "auto_job")
}

// The result of a manual compaction while restarting is kept on disk until
// the next manual job: the automatic cleanup in between must not remove it,
// or the start after it would no longer report the manual result.
func TestAutoCleanupKeepsTheRestartCompactionResult(t *testing.T) {
	newHistoryCleanupTestDB(t)
	setupAutoCleanupConfig(t, "jwt_secret_key: test\nagent_secret_key: agent\nservice_history_retention_days: 7\n")
	restarts := withRestart(t, true)
	path := testDBPath(t)

	_, err := StartDatabaseCompaction(model.HistoryVacuumModeRestart)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return restarts.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	// The process restarts and compacts, leaving the result marker.
	dbMaintenanceMu.Unlock()
	resetHistoryJobs()
	RunPendingVacuum()
	manual := currentHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, manual.State, manual.Error)
	require.True(t, manual.CompactOnly)

	f := seedHistory(t, time.Now(), 10)
	RunAutoHistoryCleanup()
	auto := currentAutoHistoryJob()
	require.Equal(t, model.HistoryCleanupSucceeded, auto.State, auto.Error)
	require.EqualValues(t, f.deleted, auto.DeletedRows)
	_, err = os.Stat(vacuumMarkerPath(path, vacuumResultFile))
	require.NoError(t, err, "the automatic cleanup removed the result of the manual compaction")

	// The next start reports the manual result again, and no automatic one.
	resetHistoryJobs()
	RunPendingVacuum()
	require.Equal(t, manual, currentHistoryJob())
	require.Equal(t, model.HistoryCleanupIdle, currentAutoHistoryJob().State)
}
