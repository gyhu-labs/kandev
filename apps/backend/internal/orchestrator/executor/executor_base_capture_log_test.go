package executor

import (
	"context"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/kandev/kandev/internal/common/logger"
)

// observeBaseCaptureLogs swaps the fixture executor's logger for an in-memory
// sink so the base capture's outcome lines can be asserted.
func observeBaseCaptureLogs(t *testing.T, executor *Executor) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zapcore.InfoLevel)
	log, err := logger.NewFromZap(zap.New(core))
	if err != nil {
		t.Fatalf("NewFromZap: %v", err)
	}
	executor.logger = log
	return logs
}

func requireBaseCaptureAttempts(t *testing.T, logs *observer.ObservedLogs, message string, level zapcore.Level, want int64) {
	t.Helper()
	entries := logs.FilterMessage(message).FilterLevelExact(level).All()
	if len(entries) != 1 {
		t.Fatalf("%q at %s logged %d times, want once", message, level, len(entries))
	}
	got, ok := entries[0].ContextMap()["attempts"]
	if !ok {
		t.Fatalf("%q has no attempts field: %v", message, entries[0].ContextMap())
	}
	if got != want {
		t.Fatalf("%q attempts = %v, want %d", message, got, want)
	}
}

// The success line says how many base-status reads it took, so a live smoke
// shows whether the retry fired or the first read won.
func TestCaptureBaseCommitLogsAttemptsOnSuccess(t *testing.T) {
	for name, tc := range map[string]struct {
		replies []gitStatusReply
		want    int64
	}{
		"first read":         {[]gitStatusReply{readyStatusReply("merge-base")}, 1},
		"after two failures": {[]gitStatusReply{statusUnavailableReply(), detailsNotReadyReply(), readyStatusReply("merge-base")}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			executor, _, _ := newBaseCaptureFixture(t, tc.replies...)
			executor.baseCommitRetryDelay = fastBaseCommitRetryDelay
			logs := observeBaseCaptureLogs(t, executor)

			executor.captureBaseCommit(context.Background(), "session-123")

			requireBaseCaptureAttempts(t, logs, "captured base commit for session", zapcore.InfoLevel, tc.want)
		})
	}
}

// The give-up warning carries the count too: 5 for an exhausted retry, 1 for
// an outcome that is not retried.
func TestCaptureBaseCommitLogsAttemptsOnGiveUp(t *testing.T) {
	for name, tc := range map[string]struct {
		reply gitStatusReply
		want  int64
	}{
		"exhausted":     {statusUnavailableReply(), 5},
		"not retryable": {codedUnavailableReply("repository_unavailable"), 1},
	} {
		t.Run(name, func(t *testing.T) {
			executor, _, _ := newBaseCaptureFixture(t, tc.reply)
			executor.baseCommitRetryDelay = fastBaseCommitRetryDelay
			logs := observeBaseCaptureLogs(t, executor)

			executor.captureBaseCommit(context.Background(), "session-123")

			requireBaseCaptureAttempts(t, logs, "failed to get git status for base commit capture", zapcore.WarnLevel, tc.want)
		})
	}
}
