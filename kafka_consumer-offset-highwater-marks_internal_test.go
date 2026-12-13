// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"context"
	stderrors "errors"
	"sync/atomic"
	"testing"

	"github.com/IBM/sarama"
	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
)

// countingWaiter is a libtime.WaiterDuration fake that counts Wait calls and returns a fixed error.
type countingWaiter struct {
	calls int
	err   error
}

func (w *countingWaiter) Wait(_ context.Context, _ libtime.Duration) error {
	w.calls++
	return w.err
}

// TestHighWaterMarksWithRetry_TransientThenSuccess is the core NUKE-DEV-GE regression: a transient
// partition leader error is retried and startup proceeds.
func TestHighWaterMarksWithRetry_TransientThenSuccess(t *testing.T) {
	var calls int32
	client := &testSaramaClient{
		partitions: []int32{0},
		getOffsetFn: func(string, int32, int64) (int64, error) {
			if atomic.AddInt32(&calls, 1) == 1 {
				return -1, sarama.ErrNotLeaderForPartition
			}
			return 42, nil
		},
	}
	waiter := &countingWaiter{}

	result, err := highWaterMarksWithRetry(
		context.Background(),
		client,
		Topic("test-topic"),
		waiter,
	)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result[Partition(0)] != Offset(42) {
		t.Errorf("expected offset 42 for partition 0, got %d", result[Partition(0)])
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("expected GetOffset called 2 times, got %d", got)
	}
	if waiter.calls != 1 {
		t.Errorf("expected waiter called 1 time, got %d", waiter.calls)
	}
}

// TestHighWaterMarksWithRetry_NonTransientFailsImmediately verifies non-transient errors stay fatal.
func TestHighWaterMarksWithRetry_NonTransientFailsImmediately(t *testing.T) {
	var calls int32
	client := &testSaramaClient{
		partitions: []int32{0},
		getOffsetFn: func(string, int32, int64) (int64, error) {
			atomic.AddInt32(&calls, 1)
			return -1, stderrors.New("boom")
		},
	}
	waiter := &countingWaiter{}

	_, err := highWaterMarksWithRetry(context.Background(), client, Topic("test-topic"), waiter)

	if err == nil {
		t.Fatalf("expected non-nil error, got nil")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("expected GetOffset called 1 time, got %d", got)
	}
	if waiter.calls != 0 {
		t.Errorf("expected waiter not called, got %d", waiter.calls)
	}
}

// TestHighWaterMarksWithRetry_ExhaustsAttempts verifies a persistently transient error is retried a
// bounded number of times and then returned.
func TestHighWaterMarksWithRetry_ExhaustsAttempts(t *testing.T) {
	var calls int32
	client := &testSaramaClient{
		partitions: []int32{0},
		getOffsetFn: func(string, int32, int64) (int64, error) {
			atomic.AddInt32(&calls, 1)
			return -1, sarama.ErrLeaderNotAvailable
		},
	}
	waiter := &countingWaiter{}

	_, err := highWaterMarksWithRetry(context.Background(), client, Topic("test-topic"), waiter)

	if err == nil {
		t.Fatalf("expected non-nil error, got nil")
	}
	if got := atomic.LoadInt32(&calls); got != highWaterMarksMaxAttempts {
		t.Errorf(
			"expected GetOffset called %d times, got %d",
			highWaterMarksMaxAttempts,
			got,
		)
	}
	if waiter.calls != highWaterMarksMaxAttempts-1 {
		t.Errorf(
			"expected waiter called %d times, got %d",
			highWaterMarksMaxAttempts-1,
			waiter.calls,
		)
	}
}

// TestHighWaterMarksWithRetry_ContextCancelled verifies the top-of-loop cancellation check returns
// before the first lookup.
func TestHighWaterMarksWithRetry_ContextCancelled(t *testing.T) {
	var calls int32
	client := &testSaramaClient{
		partitions: []int32{0},
		getOffsetFn: func(string, int32, int64) (int64, error) {
			atomic.AddInt32(&calls, 1)
			return 42, nil
		},
	}
	waiter := &countingWaiter{}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := highWaterMarksWithRetry(ctx, client, Topic("test-topic"), waiter)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Errorf("expected GetOffset called 0 times, got %d", got)
	}
}
