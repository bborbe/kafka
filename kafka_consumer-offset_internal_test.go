// Copyright (c) 2023 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"context"
	stderrors "errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
)

// fakeOffsetManager is a minimal fake for OffsetManager.
type fakeOffsetManager struct {
	nextOffset        Offset
	nextOffsetErr     error
	fallbackOffset    Offset
	markOffsetCalled  int32
	markOffsetTopic   Topic
	markOffsetPart    Partition
	markOffsetOffset  Offset
	markOffsetErr     error
	resetOffsetCalled int32
	resetOffsetOffset Offset
	resetOffsetErr    error
}

func (f *fakeOffsetManager) InitialOffset() Offset { return OffsetOldest }

func (f *fakeOffsetManager) FallbackOffset() Offset { return f.fallbackOffset }

func (f *fakeOffsetManager) NextOffset(context.Context, Topic, Partition) (Offset, error) {
	return f.nextOffset, f.nextOffsetErr
}

func (f *fakeOffsetManager) MarkOffset(
	_ context.Context,
	topic Topic,
	partition Partition,
	offset Offset,
) error {
	atomic.AddInt32(&f.markOffsetCalled, 1)
	f.markOffsetTopic = topic
	f.markOffsetPart = partition
	f.markOffsetOffset = offset
	return f.markOffsetErr
}

func (f *fakeOffsetManager) ResetOffset(
	_ context.Context,
	_ Topic,
	_ Partition,
	offset Offset,
) error {
	atomic.AddInt32(&f.resetOffsetCalled, 1)
	f.resetOffsetOffset = offset
	return f.resetOffsetErr
}

func (f *fakeOffsetManager) Close() error { return nil }

// fakeMessageHandlerBatch is a minimal fake for MessageHandlerBatch.
type fakeMessageHandlerBatch struct {
	err      error
	received [][]*sarama.ConsumerMessage
}

func (f *fakeMessageHandlerBatch) ConsumeMessages(
	_ context.Context,
	messages []*sarama.ConsumerMessage,
) error {
	f.received = append(f.received, messages)
	return f.err
}

// fakeSkipper implements corruptionSkipper by returning a fixed healthy offset.
type fakeSkipper struct {
	healthyOffset Offset
	err           error
}

func (f *fakeSkipper) FindNextHealthyOffset(
	context.Context,
	sarama.Consumer,
	Topic,
	Partition,
	Offset,
	int64,
) (Offset, error) {
	return f.healthyOffset, f.err
}

// fakeMetricsConsumer is a hand fake for MetricsConsumer + MetricsPartitionConsumer.
type fakeMetricsConsumer struct {
	corruptBatchSkippedCount int32
}

func (f *fakeMetricsConsumer) CurrentOffset(Topic, Partition, Offset) {}

func (f *fakeMetricsConsumer) HighWaterMarkOffset(Topic, Partition, Offset) {}

func (f *fakeMetricsConsumer) ErrorCounterInc(Topic, Partition, ErrorClass) {}

func (f *fakeMetricsConsumer) CorruptBatchSkippedCounterInc(Topic, Partition) {
	atomic.AddInt32(&f.corruptBatchSkippedCount, 1)
}

func (f *fakeMetricsConsumer) ConsumePartitionCreateOutOfRangeErrorInitialize(Topic, Partition) {}

func (f *fakeMetricsConsumer) ConsumePartitionCreateOutOfRangeErrorInc(Topic, Partition) {}

func (f *fakeMetricsConsumer) ConsumePartitionCreateFailureInc(Topic, Partition) {}

func (f *fakeMetricsConsumer) ConsumePartitionCreateSuccessInc(Topic, Partition) {}

func (f *fakeMetricsConsumer) ConsumePartitionCreateTotalInc(Topic, Partition) {}

// testSaramaConsumer is a minimal fake implementing sarama.Consumer for testing.
// It only implements the methods actually called by offsetConsumer in the skip path.
type testSaramaConsumer struct {
	consumePartitionCalls []struct {
		topic     string
		partition int32
		offset    int64
	}
	consumePartitionFn func(string, int32, int64) (sarama.PartitionConsumer, error)
	highWaterMarks     map[string]map[int32]int64
}

func (f *testSaramaConsumer) ConsumePartition(
	topic string,
	partition int32,
	offset int64,
) (sarama.PartitionConsumer, error) {
	f.consumePartitionCalls = append(f.consumePartitionCalls, struct {
		topic     string
		partition int32
		offset    int64
	}{topic, partition, offset})
	if f.consumePartitionFn != nil {
		return f.consumePartitionFn(topic, partition, offset)
	}
	return nil, nil
}

func (f *testSaramaConsumer) Close() error { return nil }

func (f *testSaramaConsumer) Topics() ([]string, error) { return nil, nil }

func (f *testSaramaConsumer) Partitions(topic string) ([]int32, error) { return nil, nil }

func (f *testSaramaConsumer) HighWaterMarks() map[string]map[int32]int64 {
	return f.highWaterMarks
}

func (f *testSaramaConsumer) Pause(map[string][]int32) {}

func (f *testSaramaConsumer) PauseAll() {}

func (f *testSaramaConsumer) Resume(map[string][]int32) {}

func (f *testSaramaConsumer) ResumeAll() {}

// testSaramaClient is a minimal fake implementing SaramaClient (which embeds sarama.Client).
// It only implements the methods actually called by offsetConsumer.
type testSaramaClient struct {
	partitions      []int32
	closed          bool
	getOffset       int64
	getOffsetErr    error
	getOffsetErrors []error
	getOffsetCalls  int
}

func (f *testSaramaClient) Partitions(topic string) ([]int32, error) { return f.partitions, nil }

func (f *testSaramaClient) Topics() ([]string, error) { return nil, nil }

func (f *testSaramaClient) Close() error { return nil }

func (f *testSaramaClient) Config() *sarama.Config { return nil }

func (f *testSaramaClient) Controller() (*sarama.Broker, error) { return nil, nil }

func (f *testSaramaClient) RefreshController() (*sarama.Broker, error) { return nil, nil }

func (f *testSaramaClient) Brokers() []*sarama.Broker { return nil }

func (f *testSaramaClient) Broker(int32) (*sarama.Broker, error) { return nil, nil }

func (f *testSaramaClient) WritablePartitions(topic string) ([]int32, error) { return nil, nil }

func (f *testSaramaClient) Leader(topic string, partition int32) (*sarama.Broker, error) {
	return nil, nil
}

func (f *testSaramaClient) Replicas(
	topic string,
	partition int32,
) ([]int32, error) {
	return nil, nil
}

func (f *testSaramaClient) InSyncReplicas(topic string, partition int32) ([]int32, error) {
	return nil, nil
}

func (f *testSaramaClient) OfflineReplicas(topic string, partition int32) ([]int32, error) {
	return nil, nil
}

func (f *testSaramaClient) RefreshBrokers(addrs []string) error { return nil }

func (f *testSaramaClient) RefreshMetadata(topics ...string) error { return nil }

func (f *testSaramaClient) GetOffset(topic string, partitionID int32, time int64) (int64, error) {
	f.getOffsetCalls++
	if f.getOffsetErr != nil {
		return 0, f.getOffsetErr
	}
	if len(f.getOffsetErrors) > 0 {
		err := f.getOffsetErrors[0]
		f.getOffsetErrors = f.getOffsetErrors[1:]
		return 0, err
	}
	return f.getOffset, nil
}

func (f *testSaramaClient) RefreshCoordinator(consumerGroup string) error { return nil }

func (f *testSaramaClient) TransactionCoordinator(transactionID string) (*sarama.Broker, error) {
	return nil, nil
}

func (f *testSaramaClient) RefreshTransactionCoordinator(transactionID string) error { return nil }

func (f *testSaramaClient) InitProducerID() (*sarama.InitProducerIDResponse, error) { return nil, nil }

func (f *testSaramaClient) LeastLoadedBroker() *sarama.Broker { return nil }

func (f *testSaramaClient) PartitionNotReadable(string, int32) bool { return false }

func (f *testSaramaClient) Closed() bool { return f.closed }

func (f *testSaramaClient) Coordinator(
	consumerGroup string,
) (*sarama.Broker, error) {
	return nil, nil
}

func (f *testSaramaClient) LeaderAndEpoch(
	topic string,
	partition int32,
) (*sarama.Broker, int32, error) {
	return nil, 0, nil
}

// testSaramaClientProvider is a minimal fake for SaramaClientProvider.
type testSaramaClientProvider struct {
	client *testSaramaClient
}

func (f *testSaramaClientProvider) Client(context.Context) (SaramaClient, error) {
	return f.client, nil
}

func (f *testSaramaClientProvider) Close() error { return nil }

// fakeLogSampler is a minimal fake for log.Sampler.
type fakeLogSampler struct{}

func (f *fakeLogSampler) IsSample() bool { return true }

// fakeWaiter is a minimal fake for libtime.WaiterDuration.
type fakeWaiter struct{}

func (f *fakeWaiter) Wait(context.Context, libtime.Duration) error { return nil }

func TestSkipAndAdvance_RecreatesPartitionConsumerAtAdvancedOffset(t *testing.T) {
	// This test verifies that skipAndAdvance:
	// 1. Creates a NEW partition consumer at the advanced (healthy) offset
	// 2. Returns the new consumer so the Consume loop can use it
	// 3. Increments the CorruptBatchSkipped metric once
	// It FAILS against the original broken implementation (which never recreates).

	topic := Topic("test-topic")
	partition := Partition(0)
	corruptOffset := Offset(100)
	healthyOffset := Offset(200)

	corruptPC, goodPC := setupPartitionConsumers(topic, partition, healthyOffset)

	var callCount int32
	var offsets []int64
	consumer := buildSkipTestConsumer(
		topic,
		partition,
		corruptOffset,
		healthyOffset,
		corruptPC,
		goodPC,
		&callCount,
		&offsets,
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = consumer.Consume(ctx)
		close(done)
	}()

	waitForCalls(&callCount, 2)
	cancel()
	<-done

	assertConsumePartitionCalls(t, callCount, offsets, corruptOffset, healthyOffset)
	assertMetricIncremented(t, fakeMetricsForConsumer(consumer), 1)
}

func setupPartitionConsumers(
	topic Topic,
	partition Partition,
	healthyOffset Offset,
) (*fakePartitionConsumer, *fakePartitionConsumer) {
	corruptPC := &fakePartitionConsumer{
		errors: make(chan *sarama.ConsumerError, 10),
	}
	corruptPC.errors <- &sarama.ConsumerError{
		Topic:     topic.String(),
		Partition: partition.Int32(),
		Err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
	}

	goodMsg := &sarama.ConsumerMessage{
		Topic:     topic.String(),
		Partition: partition.Int32(),
		Offset:    healthyOffset.Int64(),
	}
	goodPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}
	goodPC.messages <- goodMsg
	return corruptPC, goodPC
}

func buildSkipTestConsumer(
	topic Topic,
	partition Partition,
	corruptOffset, healthyOffset Offset,
	corruptPC *fakePartitionConsumer,
	goodPC *fakePartitionConsumer,
	callCount *int32,
	offsets *[]int64,
) *offsetConsumer {
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(topic string, partition int32, offset int64) (sarama.PartitionConsumer, error) {
			atomic.AddInt32(callCount, 1)
			*offsets = append(*offsets, offset)
			if atomic.LoadInt32(callCount) == 1 {
				return corruptPC, nil
			}
			return goodPC, nil
		},
	}

	return &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{
			client: &testSaramaClient{partitions: []int32{partition.Int32()}},
		},
		topic: topic,
		offsetManager: &fakeOffsetManager{
			nextOffset:     corruptOffset,
			fallbackOffset: OffsetOldest,
		},
		messageHandlerBatch: &fakeMessageHandlerBatch{},
		metrics:             &fakeMetricsConsumer{},
		batchSize:           BatchSize(10),
		logSampler:          &fakeLogSampler{},
		consumerOptions:     ConsumerOptions{SkipCorruptBatches: true},
		skipper:             &fakeSkipper{healthyOffset: healthyOffset},
		saramaConsumerFunc:  func(sarama.Client) (sarama.Consumer, error) { return fakeConsumer, nil },
		waiter:              &fakeWaiter{},
	}
}

func fakeMetricsForConsumer(c *offsetConsumer) *fakeMetricsConsumer {
	m, ok := c.metrics.(*fakeMetricsConsumer)
	if !ok {
		panic("expected *fakeMetricsConsumer")
	}
	return m
}

func waitForCalls(count *int32, target int32) {
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(count) >= target {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func assertConsumePartitionCalls(
	t *testing.T,
	callCount int32,
	offsets []int64,
	corruptOffset, healthyOffset Offset,
) {
	if callCount != 2 {
		t.Errorf("expected ConsumePartition called 2 times, got %d", callCount)
	}
	if len(offsets) != 2 {
		t.Errorf("expected 2 consumed offsets, got %d: %v", len(offsets), offsets)
	}
	if offsets[0] != corruptOffset.Int64() {
		t.Errorf("expected first at offset %d, got %d", corruptOffset.Int64(), offsets[0])
	}
	if offsets[1] != healthyOffset.Int64() {
		t.Errorf("expected second at healthy offset %d, got %d", healthyOffset.Int64(), offsets[1])
	}
}

func assertMetricIncremented(t *testing.T, m *fakeMetricsConsumer, expected int32) {
	if atomic.LoadInt32(&m.corruptBatchSkippedCount) != expected {
		t.Errorf(
			"expected CorruptBatchSkippedCounterInc called %d time(s), got %d",
			expected,
			m.corruptBatchSkippedCount,
		)
	}
}

// fakePartitionConsumer is a minimal in-package fake implementing
// sarama.PartitionConsumer for tests that exercise channel-close behaviour.
type fakePartitionConsumer struct {
	messages            chan *sarama.ConsumerMessage
	errors              chan *sarama.ConsumerError
	highWaterMarkOffset int64
	closeCount          int32
}

func (f *fakePartitionConsumer) AsyncClose() {}

func (f *fakePartitionConsumer) Close() error {
	atomic.AddInt32(&f.closeCount, 1)
	return nil
}

func (f *fakePartitionConsumer) isClosed() bool {
	return atomic.LoadInt32(&f.closeCount) > 0
}

func (f *fakePartitionConsumer) Messages() <-chan *sarama.ConsumerMessage { return f.messages }

func (f *fakePartitionConsumer) Errors() <-chan *sarama.ConsumerError { return f.errors }

func (f *fakePartitionConsumer) HighWaterMarkOffset() int64 {
	if f.highWaterMarkOffset != 0 {
		return f.highWaterMarkOffset
	}
	return 0
}

func (f *fakePartitionConsumer) Pause() {}

func (f *fakePartitionConsumer) Resume() {}

func (f *fakePartitionConsumer) IsPaused() bool { return false }

func newOffsetConsumerForTest(batchSize int) *offsetConsumer {
	return &offsetConsumer{
		batchSize:    BatchSize(batchSize),
		errorHandler: NewConsumerErrorHandler(NewMetrics()),
		metrics:      &fakeMetricsConsumer{},
	}
}

func TestConsumeMessages_OuterErrorsChannelClosed(t *testing.T) {
	pc := &fakePartitionConsumer{}
	errCh := make(chan *sarama.ConsumerError)
	close(errCh)
	pc.errors = errCh

	result, err := newOffsetConsumerForTest(1).consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(err, errPartitionConsumerClosed) {
		t.Errorf("expected errPartitionConsumerClosed, got: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestConsumeMessages_OuterMessagesChannelClosed(t *testing.T) {
	pc := &fakePartitionConsumer{}
	msgCh := make(chan *sarama.ConsumerMessage)
	close(msgCh)
	pc.messages = msgCh

	result, err := newOffsetConsumerForTest(1).consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(err, errPartitionConsumerClosed) {
		t.Errorf("expected errPartitionConsumerClosed, got: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestConsumeMessages_InnerErrorsChannelClosed(t *testing.T) {
	pc := &fakePartitionConsumer{}
	msgCh := make(chan *sarama.ConsumerMessage, 1)
	msgCh <- &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 0}
	pc.messages = msgCh

	errCh := make(chan *sarama.ConsumerError)
	close(errCh)
	pc.errors = errCh

	_, err := newOffsetConsumerForTest(5).consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(err, errPartitionConsumerClosed) {
		t.Errorf("expected errPartitionConsumerClosed, got: %v", err)
	}
}

func TestConsumeMessages_InnerMessagesChannelClosed(t *testing.T) {
	pc := &fakePartitionConsumer{}
	msgCh := make(chan *sarama.ConsumerMessage, 1)
	msgCh <- &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 0}
	close(msgCh)
	pc.messages = msgCh

	_, err := newOffsetConsumerForTest(5).consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(err, errPartitionConsumerClosed) {
		t.Errorf("expected errPartitionConsumerClosed, got: %v", err)
	}
}

func newClosedErrorsPartitionConsumer() *fakePartitionConsumer {
	errCh := make(chan *sarama.ConsumerError)
	close(errCh)
	return &fakePartitionConsumer{errors: errCh}
}

func newClosedRecoveryConsumer(
	client *testSaramaClient,
	fakeConsumer sarama.Consumer,
	offsetManager *fakeOffsetManager,
	handler *fakeMessageHandlerBatch,
	batchSize int,
) *offsetConsumer {
	return &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{client: client},
		topic:                Topic("test-topic"),
		offsetManager:        offsetManager,
		messageHandlerBatch:  handler,
		metrics:              &fakeMetricsConsumer{},
		batchSize:            BatchSize(batchSize),
		logSampler:           &fakeLogSampler{},
		errorHandler:         NewConsumerErrorHandler(NewMetrics()),
		skipper:              &fakeSkipper{},
		saramaConsumerFunc: func(sarama.Client) (sarama.Consumer, error) {
			return fakeConsumer, nil
		},
		waiter: &fakeWaiter{},
	}
}

// TestConsume_PartitionConsumerClosed_RecoversAndContinues drives a partition whose first
// consumer has a closed Errors() channel. The run must recreate the consumer exactly once at the
// last good offset and deliver the replacement's message to the batch handler.
func TestConsume_PartitionConsumerClosed_RecoversAndContinues(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	nextOffset := Offset(100)

	closedPC := newClosedErrorsPartitionConsumer()
	goodPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
		errors:   make(chan *sarama.ConsumerError, 10),
	}
	goodPC.messages <- &sarama.ConsumerMessage{
		Topic:     topic.String(),
		Partition: partition.Int32(),
		Offset:    nextOffset.Int64(),
	}

	var calls int32
	var offsets []int64
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(_ string, _ int32, offset int64) (sarama.PartitionConsumer, error) {
			offsets = append(offsets, offset)
			if atomic.AddInt32(&calls, 1) == 1 {
				return closedPC, nil
			}
			return goodPC, nil
		},
	}
	offsetManager := &fakeOffsetManager{
		nextOffset:     nextOffset,
		fallbackOffset: OffsetOldest,
	}
	handler := &fakeMessageHandlerBatch{}
	c := newClosedRecoveryConsumer(
		&testSaramaClient{partitions: []int32{partition.Int32()}},
		fakeConsumer,
		offsetManager,
		handler,
		1,
	)

	ctx, cancel := context.WithCancel(context.Background())
	var consumeErr error
	done := make(chan struct{})
	go func() {
		consumeErr = c.Consume(ctx)
		close(done)
	}()

	waitForCalls(&offsetManager.markOffsetCalled, 1)
	cancel()
	<-done

	if len(handler.received) != 1 || len(handler.received[0]) != 1 {
		t.Fatalf("expected one batch of one message, got %v", handler.received)
	}
	if handler.received[0][0].Offset != nextOffset.Int64() {
		t.Errorf(
			"expected delivered message offset %d, got %d",
			nextOffset.Int64(),
			handler.received[0][0].Offset,
		)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Errorf("expected 2 ConsumePartition calls (1 recreation), got %d", got)
	}
	if len(offsets) != 2 || offsets[1] != nextOffset.Int64() {
		t.Errorf("expected recreation at offset %d, got offsets %v", nextOffset.Int64(), offsets)
	}
	if !closedPC.isClosed() {
		t.Errorf("expected the dead partition consumer to be closed before recreation")
	}
	if !errors.Is(consumeErr, context.Canceled) {
		t.Errorf("expected Consume to end with context.Canceled, got: %v", consumeErr)
	}
}

// partitionDispatchConsumer overrides ConsumePartition so the two partition goroutines dispatch
// without appending to testSaramaConsumer.consumePartitionCalls, which is not concurrency-safe.
type partitionDispatchConsumer struct {
	*testSaramaConsumer
	fn func(partition int32, offset int64) (sarama.PartitionConsumer, error)
}

func (c *partitionDispatchConsumer) ConsumePartition(
	_ string,
	partition int32,
	offset int64,
) (sarama.PartitionConsumer, error) {
	return c.fn(partition, offset)
}

// TestConsume_TwoPartitions_OneClosedDoesNotAbortTheOther locks the NUKE-PROD-AJ failure mode:
// one partition's normal channel teardown must not escalate to a whole-consumer abort. Each
// partition must recover once and keep running until the context is cancelled.
func TestConsume_TwoPartitions_OneClosedDoesNotAbortTheOther(t *testing.T) {
	var count0, count1 int32
	dispatch := func(partition int32, _ int64) (sarama.PartitionConsumer, error) {
		switch {
		case partition == 0 && atomic.AddInt32(&count0, 1) == 1:
			return newClosedErrorsPartitionConsumer(), nil
		case partition == 1 && atomic.AddInt32(&count1, 1) == 1:
			return newClosedErrorsPartitionConsumer(), nil
		}
		return &fakePartitionConsumer{
			messages: make(chan *sarama.ConsumerMessage),
			errors:   make(chan *sarama.ConsumerError),
		}, nil
	}
	c := newClosedRecoveryConsumer(
		&testSaramaClient{partitions: []int32{0, 1}},
		&partitionDispatchConsumer{testSaramaConsumer: &testSaramaConsumer{}, fn: dispatch},
		&fakeOffsetManager{nextOffset: Offset(100), fallbackOffset: OffsetOldest},
		&fakeMessageHandlerBatch{},
		1,
	)

	ctx, cancel := context.WithCancel(context.Background())
	var consumeErr error
	done := make(chan struct{})
	go func() {
		consumeErr = c.Consume(ctx)
		close(done)
	}()

	waitForCalls(&count0, 2)
	waitForCalls(&count1, 2)
	cancel()
	<-done

	if consumeErr == nil {
		t.Fatalf("expected Consume to return an error after cancellation")
	}
	if !errors.Is(consumeErr, context.Canceled) {
		t.Errorf("expected context.Canceled, got: %v", consumeErr)
	}
	if errors.Is(consumeErr, errPartitionConsumerClosed) {
		t.Errorf("a closed partition must not abort the whole consumer: %v", consumeErr)
	}
	if got := atomic.LoadInt32(&count0); got != 2 {
		t.Errorf("expected partition 0 to recover exactly once, got %d calls", got)
	}
	if got := atomic.LoadInt32(&count1); got != 2 {
		t.Errorf("expected partition 1 to recover exactly once, got %d calls", got)
	}
}

// TestRecoverFromConsumeError_PartitionConsumerClosed_RecreatesAtNextOffsetAndLogsWarn asserts the
// replacement is created at the recorded nextOffset and that exactly one WARN line names the
// partition, that offset and the attempt number.
func TestRecoverFromConsumeError_PartitionConsumerClosed_RecreatesAtNextOffsetAndLogsWarn(
	t *testing.T,
) {
	topic := Topic("test-topic")
	partition := Partition(0)
	nextOffset := Offset(123)

	oldPC := newClosedErrorsPartitionConsumer()
	newPC := &fakePartitionConsumer{}
	var calls int32
	var offsets []int64
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(_ string, _ int32, offset int64) (sarama.PartitionConsumer, error) {
			atomic.AddInt32(&calls, 1)
			offsets = append(offsets, offset)
			return newPC, nil
		},
	}
	c := &offsetConsumer{
		topic:         topic,
		offsetManager: &fakeOffsetManager{fallbackOffset: OffsetOldest},
		metrics:       &fakeMetricsConsumer{},
	}

	var gotPC sarama.PartitionConsumer
	var gotOffset Offset
	var handled bool
	var recoverErr error
	captured := captureStderrDuring(t, func() {
		gotPC, gotOffset, handled, recoverErr = c.recoverFromConsumeError(
			context.Background(),
			&testSaramaClient{},
			fakeConsumer,
			oldPC,
			partition,
			nextOffset,
			2,
			errPartitionConsumerClosed,
		)
	})

	if recoverErr != nil {
		t.Fatalf("unexpected error: %v", recoverErr)
	}
	if !handled {
		t.Fatalf("expected the closed consumer to be handled")
	}
	if gotPC != newPC {
		t.Errorf("expected the recreated partition consumer to be returned")
	}
	if gotOffset != nextOffset {
		t.Errorf("expected offset %s, got %s", nextOffset, gotOffset)
	}
	if !oldPC.isClosed() {
		t.Errorf("expected the dead partition consumer to be closed")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("expected exactly 1 recreation, got %d", got)
	}
	if len(offsets) != 1 || offsets[0] != nextOffset.Int64() {
		t.Errorf("expected recreation at offset %d, got offsets %v", nextOffset.Int64(), offsets)
	}
	assertClosedRecoveryWarnLine(t, captured, topic, nextOffset, 2)
}

// captureStderrDuring runs fn with glog writing to stderr and returns everything written.
func captureStderrDuring(t *testing.T, fn func()) string {
	t.Helper()
	if err := flag.Set("logtostderr", "true"); err != nil {
		t.Fatalf("set logtostderr flag: %v", err)
	}
	defer func() {
		if err := flag.Set("logtostderr", "false"); err != nil {
			t.Errorf("reset logtostderr flag: %v", err)
		}
	}()

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("create pipe: %v", err)
	}
	old := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = old }()

	fn()

	w.Close()
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read captured stderr: %v", err)
	}
	return string(out)
}

// assertClosedRecoveryWarnLine asserts exactly one WARN line names the partition, offset and
// attempt number.
func assertClosedRecoveryWarnLine(
	t *testing.T,
	captured string,
	topic Topic,
	offset Offset,
	attempt int,
) {
	t.Helper()
	warnLines := 0
	for _, line := range strings.Split(captured, "\n") {
		if !strings.Contains(line, "partition consumer closed") {
			continue
		}
		warnLines++
		if !strings.HasPrefix(line, "W") {
			t.Errorf("expected WARN log line, got: %s", line)
		}
		for _, want := range []string{
			topic.String(),
			offset.String(),
			fmt.Sprintf("attempt %d", attempt),
		} {
			if !strings.Contains(line, want) {
				t.Errorf("expected WARN line to contain %q, got: %s", want, line)
			}
		}
	}
	if warnLines != 1 {
		t.Errorf("expected exactly 1 WARN line, got %d: %s", warnLines, captured)
	}
}

// TestConsume_PartitionConsumerClosed_ClientClosedFailsWithoutRecreation verifies a permanently
// closed client propagates the error without attempting recreation.
func TestConsume_PartitionConsumerClosed_ClientClosedFailsWithoutRecreation(t *testing.T) {
	partition := Partition(0)
	closedPC := newClosedErrorsPartitionConsumer()

	var calls int32
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			atomic.AddInt32(&calls, 1)
			return closedPC, nil
		},
	}
	c := newClosedRecoveryConsumer(
		&testSaramaClient{partitions: []int32{partition.Int32()}, closed: true},
		fakeConsumer,
		&fakeOffsetManager{nextOffset: Offset(100), fallbackOffset: OffsetOldest},
		&fakeMessageHandlerBatch{},
		1,
	)

	consumeErr := c.Consume(context.Background())
	if consumeErr == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(consumeErr, errPartitionConsumerClosed) {
		t.Errorf("expected errPartitionConsumerClosed in error chain, got: %v", consumeErr)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("expected no recreation (only the initial create), got %d calls", got)
	}
}

// TestConsume_PartitionConsumerClosed_BoundedAfterThreeRecoveries drives four consecutive closed
// channels with no successful batch between them. The first three are recovered; the fourth
// propagates.
func TestConsume_PartitionConsumerClosed_BoundedAfterThreeRecoveries(t *testing.T) {
	var calls int32
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			atomic.AddInt32(&calls, 1)
			return newClosedErrorsPartitionConsumer(), nil
		},
	}
	c := newClosedRecoveryConsumer(
		&testSaramaClient{partitions: []int32{0}},
		fakeConsumer,
		&fakeOffsetManager{nextOffset: Offset(100), fallbackOffset: OffsetOldest},
		&fakeMessageHandlerBatch{},
		1,
	)

	consumeErr := c.Consume(context.Background())
	if consumeErr == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(consumeErr, errPartitionConsumerClosed) {
		t.Errorf("expected errPartitionConsumerClosed in error chain, got: %v", consumeErr)
	}
	if got := atomic.LoadInt32(&calls); got != 4 {
		t.Errorf("expected 1 initial create plus 3 recoveries = 4 calls, got %d", got)
	}
}

// TestConsume_PartitionConsumerClosed_SuccessfulBatchResetsAttemptCounter drives
// recovery, recovery, successful batch, recovery, recovery. A counter that never resets would
// propagate on the third recovery; a resetting counter recovers and only ends on cancellation.
func TestConsume_PartitionConsumerClosed_SuccessfulBatchResetsAttemptCounter(t *testing.T) {
	messagePC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 1),
		errors:   make(chan *sarama.ConsumerError, 10),
	}
	messagePC.messages <- &sarama.ConsumerMessage{
		Topic:     "test-topic",
		Partition: 0,
		Offset:    100,
	}
	close(messagePC.messages)

	blockingPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage),
		errors:   make(chan *sarama.ConsumerError),
	}
	pcs := []sarama.PartitionConsumer{
		newClosedErrorsPartitionConsumer(),
		newClosedErrorsPartitionConsumer(),
		messagePC,
		newClosedErrorsPartitionConsumer(),
		newClosedErrorsPartitionConsumer(),
		blockingPC,
	}

	var calls int32
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			index := int(atomic.AddInt32(&calls, 1)) - 1
			if index >= len(pcs) {
				return nil, stderrors.New("unexpected extra ConsumePartition call")
			}
			return pcs[index], nil
		},
	}
	offsetManager := &fakeOffsetManager{
		nextOffset:     Offset(100),
		fallbackOffset: OffsetOldest,
	}
	handler := &fakeMessageHandlerBatch{}
	c := newClosedRecoveryConsumer(
		&testSaramaClient{partitions: []int32{0}},
		fakeConsumer,
		offsetManager,
		handler,
		1,
	)

	ctx, cancel := context.WithCancel(context.Background())
	var consumeErr error
	done := make(chan struct{})
	go func() {
		consumeErr = c.Consume(ctx)
		close(done)
	}()

	waitForCalls(&calls, 6)
	cancel()
	<-done

	if len(handler.received) != 1 {
		t.Fatalf("expected 1 successful batch, got %d", len(handler.received))
	}
	if errors.Is(consumeErr, errPartitionConsumerClosed) {
		t.Errorf("expected the reset counter to recover, got: %v", consumeErr)
	}
	if !errors.Is(consumeErr, context.Canceled) {
		t.Errorf("expected Consume to end with context.Canceled, got: %v", consumeErr)
	}
	if got := atomic.LoadInt32(&calls); got != 6 {
		t.Errorf("expected 6 ConsumePartition calls, got %d", got)
	}
}

func TestConsumeMessages_ContextCancelled(t *testing.T) {
	pc := &fakePartitionConsumer{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := newOffsetConsumerForTest(1).consumeMessages(ctx, pc)

	if err != context.Canceled {
		t.Errorf("expected context.Canceled, got: %v", err)
	}
}

func TestConsumeMessages_SingleMessageThenDefault(t *testing.T) {
	pc := &fakePartitionConsumer{}
	msgCh := make(chan *sarama.ConsumerMessage, 1)
	msgCh <- &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: 0}
	pc.messages = msgCh

	result, err := newOffsetConsumerForTest(5).consumeMessages(context.Background(), pc)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if len(result) != 1 {
		t.Errorf("expected 1 message, got %d", len(result))
	}
}

func TestConsumeMessages_PacketDecodingError_SkipOff_PropagatesError(t *testing.T) {
	pc := &fakePartitionConsumer{}
	errCh := make(chan *sarama.ConsumerError, 1)
	errCh <- &sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
	}
	pc.errors = errCh

	consumer := newOffsetConsumerForTest(1)
	consumer.consumerOptions.SkipCorruptBatches = false

	result, err := consumer.consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestConsumeMessages_PacketDecodingError_SkipOn_ReturnsSentinel(t *testing.T) {
	pc := &fakePartitionConsumer{}
	errCh := make(chan *sarama.ConsumerError, 1)
	errCh <- &sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
	}
	pc.errors = errCh

	consumer := newOffsetConsumerForTest(1)
	consumer.consumerOptions.SkipCorruptBatches = true

	result, err := consumer.consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "skip corrupt batch") {
		t.Errorf("expected sentinel error 'skip corrupt batch', got: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestConsumerErrorHandler_HandleError_ReturnsNonNil(t *testing.T) {
	handler := NewConsumerErrorHandler(NewMetrics())

	err := handler.HandleError(&sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
	})

	if err == nil {
		t.Errorf("expected non-nil error, got nil")
	}
}

func TestIsCorruptionError_PacketDecodingError(t *testing.T) {
	err := sarama.PacketDecodingError{Info: "CRC mismatch"}
	if !IsCorruptionError(&err) {
		t.Errorf("expected IsCorruptionError to return true for PacketDecodingError")
	}
}

func TestIsCorruptionError_CRCInMessage(t *testing.T) {
	err := sarama.PacketDecodingError{Info: "message contents does not match data"}
	if !IsCorruptionError(&err) {
		t.Errorf("expected IsCorruptionError to return true for message contents mismatch")
	}
}

func TestIsCorruptionError_NilError(t *testing.T) {
	if IsCorruptionError(nil) {
		t.Errorf("expected IsCorruptionError to return false for nil")
	}
}

func TestIsCorruptionError_GenericError(t *testing.T) {
	err := sarama.PacketDecodingError{Info: "some generic error"}
	if IsCorruptionError(&err) {
		t.Errorf("expected IsCorruptionError to return false for generic error")
	}
}

func TestWithSkipCorruptBatches_Option(t *testing.T) {
	opts := ConsumerOptions{}
	WithSkipCorruptBatches(true)(&opts)
	if !opts.SkipCorruptBatches {
		t.Errorf("expected SkipCorruptBatches to be true")
	}

	opts = ConsumerOptions{}
	WithSkipCorruptBatches(false)(&opts)
	if opts.SkipCorruptBatches {
		t.Errorf("expected SkipCorruptBatches to be false")
	}
}

// TestSkipAndAdvance_FindNextHealthyOffsetError tests that when FindNextHealthyOffset
// returns an error, skipAndAdvance propagates it without leaking the old consumer.
func TestSkipAndAdvance_FindNextHealthyOffsetError(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	corruptOffset := Offset(100)

	oldPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}

	skipErr := stderrors.New("find next healthy offset failed")
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			return oldPC, nil
		},
	}

	c := &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{
			client: &testSaramaClient{partitions: []int32{partition.Int32()}},
		},
		topic: topic,
		offsetManager: &fakeOffsetManager{
			nextOffset:     corruptOffset,
			fallbackOffset: OffsetOldest,
		},
		messageHandlerBatch: &fakeMessageHandlerBatch{},
		metrics:             &fakeMetricsConsumer{},
		batchSize:           BatchSize(10),
		logSampler:          &fakeLogSampler{},
		consumerOptions:     ConsumerOptions{SkipCorruptBatches: true},
		skipper:             &fakeSkipper{healthyOffset: 0, err: skipErr},
		saramaConsumerFunc:  func(sarama.Client) (sarama.Consumer, error) { return fakeConsumer, nil },
		waiter:              &fakeWaiter{},
	}

	newPC, _, err := c.skipAndAdvance(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		corruptOffset,
	)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if newPC != nil {
		t.Errorf("expected nil newPC on error, got %v", newPC)
	}
	if !oldPC.isClosed() {
		t.Errorf("expected old partition consumer to be closed on error")
	}
}

// TestSkipAndAdvance_CreatePartitionConsumerError tests that when CreatePartitionConsumer
// fails at the healthy offset, skipAndAdvance returns an error after closing the old consumer.
func TestSkipAndAdvance_CreatePartitionConsumerError(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	corruptOffset := Offset(100)
	healthyOffset := Offset(200)

	oldPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}

	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(topic string, partition int32, offset int64) (sarama.PartitionConsumer, error) {
			if offset == healthyOffset.Int64() {
				return nil, stderrors.New("create partition consumer failed")
			}
			return oldPC, nil
		},
	}

	c := &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{
			client: &testSaramaClient{partitions: []int32{partition.Int32()}},
		},
		topic: topic,
		offsetManager: &fakeOffsetManager{
			nextOffset:     corruptOffset,
			fallbackOffset: OffsetOldest,
		},
		messageHandlerBatch: &fakeMessageHandlerBatch{},
		metrics:             &fakeMetricsConsumer{},
		batchSize:           BatchSize(10),
		logSampler:          &fakeLogSampler{},
		consumerOptions:     ConsumerOptions{SkipCorruptBatches: true},
		skipper:             &fakeSkipper{healthyOffset: healthyOffset},
		saramaConsumerFunc:  func(sarama.Client) (sarama.Consumer, error) { return fakeConsumer, nil },
		waiter:              &fakeWaiter{},
	}

	newPC, _, err := c.skipAndAdvance(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		corruptOffset,
	)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if newPC != nil {
		t.Errorf("expected nil newPC on error, got %v", newPC)
	}
	if !oldPC.isClosed() {
		t.Errorf("expected old partition consumer to be closed on error")
	}
}

// TestSkipAndAdvance_NewOffsetNegative_UsesHighWaterMark tests that when FindNextHealthyOffset
// returns -1 (corruption to end), skipAndAdvance recreates the consumer at the high water mark.
func TestSkipAndAdvance_NewOffsetNegative_UsesHighWaterMark(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	corruptOffset := Offset(100)
	highWaterMark := int64(500)

	oldPC := &fakePartitionConsumer{
		messages:            make(chan *sarama.ConsumerMessage, 10),
		highWaterMarkOffset: highWaterMark,
	}

	newPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}

	var consumedOffsets []int64
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(topic string, partition int32, offset int64) (sarama.PartitionConsumer, error) {
			consumedOffsets = append(consumedOffsets, offset)
			if offset == highWaterMark {
				return newPC, nil
			}
			return oldPC, nil
		},
	}

	c := &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{
			client: &testSaramaClient{partitions: []int32{partition.Int32()}},
		},
		topic: topic,
		offsetManager: &fakeOffsetManager{
			nextOffset:     corruptOffset,
			fallbackOffset: OffsetOldest,
		},
		messageHandlerBatch: &fakeMessageHandlerBatch{},
		metrics:             &fakeMetricsConsumer{},
		batchSize:           BatchSize(10),
		logSampler:          &fakeLogSampler{},
		consumerOptions:     ConsumerOptions{SkipCorruptBatches: true},
		skipper:             &fakeSkipper{healthyOffset: Offset(-1)},
		saramaConsumerFunc:  func(sarama.Client) (sarama.Consumer, error) { return fakeConsumer, nil },
		waiter:              &fakeWaiter{},
	}

	resultPC, resultOffset, err := c.skipAndAdvance(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		corruptOffset,
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resultPC == nil {
		t.Fatalf("expected non-nil newPC")
	}
	if resultOffset != Offset(highWaterMark) {
		t.Errorf("expected offset %d, got %d", highWaterMark, resultOffset)
	}
	// With fakeSkipper returning -1, skipAndAdvance uses HWM directly without probing
	// so only one ConsumePartition call happens (at HWM)
	if len(consumedOffsets) != 1 || consumedOffsets[0] != highWaterMark {
		t.Errorf("expected consumed offset [500], got %v", consumedOffsets)
	}
}

// TestSkipAndAdvance_PersistsHealthyOffsetThroughOffsetManager verifies that a successful skip
// records the first healthy offset through the configured OffsetManager before recreating the
// partition consumer, so a durable offset store can resume past the corrupt range after a restart.
func TestSkipAndAdvance_PersistsHealthyOffsetThroughOffsetManager(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	corruptOffset := Offset(100)
	healthyOffset := Offset(200)

	om := &fakeOffsetManager{fallbackOffset: OffsetOldest}
	oldPC := &fakePartitionConsumer{
		messages:            make(chan *sarama.ConsumerMessage, 10),
		highWaterMarkOffset: 1000,
	}
	newPC := &fakePartitionConsumer{messages: make(chan *sarama.ConsumerMessage, 10)}
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			return newPC, nil
		},
	}
	c := &offsetConsumer{
		topic:           topic,
		offsetManager:   om,
		metrics:         &fakeMetricsConsumer{},
		consumerOptions: ConsumerOptions{SkipCorruptBatches: true},
		skipper:         &fakeSkipper{healthyOffset: healthyOffset},
	}

	resultPC, resultOffset, err := c.skipAndAdvance(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		corruptOffset,
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resultPC != newPC {
		t.Errorf("expected the recreated partition consumer to be returned")
	}
	if resultOffset != healthyOffset {
		t.Errorf("expected offset %d, got %d", healthyOffset, resultOffset)
	}
	if got := atomic.LoadInt32(&om.markOffsetCalled); got != 1 {
		t.Errorf("expected MarkOffset called 1 time, got %d", got)
	}
	if om.markOffsetTopic != topic {
		t.Errorf("expected MarkOffset topic %q, got %q", topic, om.markOffsetTopic)
	}
	if om.markOffsetPart != partition {
		t.Errorf("expected MarkOffset partition %d, got %d", partition, om.markOffsetPart)
	}
	if om.markOffsetOffset != healthyOffset {
		t.Errorf("expected MarkOffset offset %d, got %d", healthyOffset, om.markOffsetOffset)
	}
}

// TestSkipAndAdvance_PersistsHighWaterMarkWhenCorruptionExtendsToEnd verifies that when the corrupt
// range reaches the end of the partition, the high water mark is persisted as the resume position.
func TestSkipAndAdvance_PersistsHighWaterMarkWhenCorruptionExtendsToEnd(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	corruptOffset := Offset(100)
	highWaterMark := int64(500)

	om := &fakeOffsetManager{fallbackOffset: OffsetOldest}
	oldPC := &fakePartitionConsumer{
		messages:            make(chan *sarama.ConsumerMessage, 10),
		highWaterMarkOffset: highWaterMark,
	}
	newPC := &fakePartitionConsumer{messages: make(chan *sarama.ConsumerMessage, 10)}
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			return newPC, nil
		},
	}
	c := &offsetConsumer{
		topic:           topic,
		offsetManager:   om,
		metrics:         &fakeMetricsConsumer{},
		consumerOptions: ConsumerOptions{SkipCorruptBatches: true},
		skipper:         &fakeSkipper{healthyOffset: Offset(-1)},
	}

	resultPC, resultOffset, err := c.skipAndAdvance(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		corruptOffset,
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resultPC != newPC {
		t.Errorf("expected the recreated partition consumer to be returned")
	}
	if resultOffset != Offset(highWaterMark) {
		t.Errorf("expected offset %d, got %d", highWaterMark, resultOffset)
	}
	if om.markOffsetOffset != Offset(highWaterMark) {
		t.Errorf("expected MarkOffset offset %d, got %d", highWaterMark, om.markOffsetOffset)
	}
	if got := atomic.LoadInt32(&om.markOffsetCalled); got != 1 {
		t.Errorf("expected MarkOffset called 1 time, got %d", got)
	}
}

// TestSkipAndAdvance_MarkOffsetError_PropagatesWithoutRecreating verifies that a failed store write
// fails the skip loudly and does not leak a replacement partition consumer.
func TestSkipAndAdvance_MarkOffsetError_PropagatesWithoutRecreating(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	corruptOffset := Offset(100)
	healthyOffset := Offset(200)

	om := &fakeOffsetManager{
		fallbackOffset: OffsetOldest,
		markOffsetErr:  stderrors.New("offset store unavailable"),
	}
	oldPC := &fakePartitionConsumer{
		messages:            make(chan *sarama.ConsumerMessage, 10),
		highWaterMarkOffset: 1000,
	}
	newPC := &fakePartitionConsumer{messages: make(chan *sarama.ConsumerMessage, 10)}
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			return newPC, nil
		},
	}
	c := &offsetConsumer{
		topic:           topic,
		offsetManager:   om,
		metrics:         &fakeMetricsConsumer{},
		consumerOptions: ConsumerOptions{SkipCorruptBatches: true},
		skipper:         &fakeSkipper{healthyOffset: healthyOffset},
	}

	resultPC, _, err := c.skipAndAdvance(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		corruptOffset,
	)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if resultPC != nil {
		t.Errorf("expected nil consumer on store failure, got %v", resultPC)
	}
	if len(fakeConsumer.consumePartitionCalls) != 0 {
		t.Errorf(
			"expected no replacement partition consumer after failed store write, got %d calls",
			len(fakeConsumer.consumePartitionCalls),
		)
	}
	if !oldPC.isClosed() {
		t.Errorf("expected old partition consumer to be closed")
	}
}

// TestDefaultCorruptionSkipper_IsOffsetGood tests isOffsetGood directly.
func TestDefaultCorruptionSkipper_IsOffsetGood(t *testing.T) {
	t.Run("good message returns true", testIsOffsetGoodGoodMessage)
	t.Run("corruption error returns false", testIsOffsetGoodCorruptionError)
	t.Run("non-corruption error propagates", testIsOffsetGoodNonCorruptionError)
}

func testIsOffsetGoodGoodMessage(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	pc := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 1),
	}
	pc.messages <- &sarama.ConsumerMessage{Topic: topic.String(), Partition: partition.Int32(), Offset: 100}

	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) { return pc, nil },
	}

	skipper := &defaultCorruptionSkipper{}
	good, err := skipper.isOffsetGood(
		context.Background(),
		fakeConsumer,
		topic,
		partition,
		Offset(100),
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !good {
		t.Errorf("expected good=true for valid message")
	}
}

func testIsOffsetGoodCorruptionError(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	pc := &fakePartitionConsumer{
		errors: make(chan *sarama.ConsumerError, 1),
	}
	pc.errors <- &sarama.ConsumerError{
		Topic:     topic.String(),
		Partition: partition.Int32(),
		Err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
	}

	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) { return pc, nil },
	}

	skipper := &defaultCorruptionSkipper{}
	good, err := skipper.isOffsetGood(
		context.Background(),
		fakeConsumer,
		topic,
		partition,
		Offset(100),
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if good {
		t.Errorf("expected good=false for corruption error")
	}
}

func testIsOffsetGoodNonCorruptionError(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	innerErr := stderrors.New("some other error")
	pc := &fakePartitionConsumer{
		errors: make(chan *sarama.ConsumerError, 1),
	}
	pc.errors <- &sarama.ConsumerError{
		Topic:     topic.String(),
		Partition: partition.Int32(),
		Err:       innerErr,
	}

	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) { return pc, nil },
	}

	skipper := &defaultCorruptionSkipper{}
	_, err := skipper.isOffsetGood(
		context.Background(),
		fakeConsumer,
		topic,
		partition,
		Offset(100),
	)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
}

// The offset-out-of-range self-heal tests below use plain testing.T, NOT Ginkgo,
// by explicit spec constraint (specs/completed/002-offset-out-of-range-self-heal.md):
// this package already runs a single Ginkgo suite via kafka_suite_test.go
// (one-RunSpecs-per-binary), and these tests follow the file's existing
// in-package fake pattern (fakePartitionConsumer / newOffsetConsumerForTest).
func TestWithAutoResetOffsetOutOfRange_Option(t *testing.T) {
	opts := ConsumerOptions{}
	WithAutoResetOffsetOutOfRange(true)(&opts)
	if !opts.AutoResetOffsetOutOfRange {
		t.Errorf("expected AutoResetOffsetOutOfRange to be true")
	}

	opts = ConsumerOptions{}
	WithAutoResetOffsetOutOfRange(false)(&opts)
	if opts.AutoResetOffsetOutOfRange {
		t.Errorf("expected AutoResetOffsetOutOfRange to be false")
	}
}

func TestIsOffsetOutOfRange(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "sarama ErrOffsetOutOfRange",
			err:  sarama.ErrOffsetOutOfRange,
			want: true,
		},
		{
			name: "sarama KError ErrOffsetOutOfRange",
			err:  sarama.KError(sarama.ErrOffsetOutOfRange),
			want: true,
		},
		{
			name: "bborbe-wrapped ErrOffsetOutOfRange",
			err:  errors.Wrapf(ctx, sarama.ErrOffsetOutOfRange, "wrapped error"),
			want: true,
		},
		{
			name: "bborbe-wrapped KError ErrOffsetOutOfRange",
			err:  errors.Wrapf(ctx, sarama.KError(sarama.ErrOffsetOutOfRange), "wrapped kerror"),
			want: true,
		},
		{
			name: "string fallback OutOfRangeErrorMessage",
			err:  stderrors.New(OutOfRangeErrorMessage),
			want: true,
		},
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "unrelated KError",
			err:  sarama.ErrNotLeaderForPartition,
			want: false,
		},
		{
			name: "unrelated error",
			err:  stderrors.New("some other error"),
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsOffsetOutOfRange(tt.err); got != tt.want {
				t.Errorf("IsOffsetOutOfRange() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsTransientBrokerError(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "sarama ErrNotLeaderForPartition",
			err:  sarama.ErrNotLeaderForPartition,
			want: true,
		},
		{
			name: "sarama ErrUnknownTopicOrPartition",
			err:  sarama.ErrUnknownTopicOrPartition,
			want: true,
		},
		{
			name: "sarama ErrNotCoordinatorForConsumer",
			err:  sarama.ErrNotCoordinatorForConsumer,
			want: true,
		},
		{
			name: "bborbe-wrapped ErrNotLeaderForPartition",
			err:  errors.Wrapf(ctx, sarama.ErrNotLeaderForPartition, "wrapped"),
			want: true,
		},
		{
			name: "bborbe-wrapped ErrUnknownTopicOrPartition",
			err:  errors.Wrapf(ctx, sarama.ErrUnknownTopicOrPartition, "wrapped"),
			want: true,
		},
		{
			name: "bborbe-wrapped ErrNotCoordinatorForConsumer",
			err:  errors.Wrapf(ctx, sarama.ErrNotCoordinatorForConsumer, "wrapped"),
			want: true,
		},
		{
			name: "sarama ErrBrokerNotAvailable",
			err:  sarama.ErrBrokerNotAvailable,
			want: true,
		},
		{
			name: "io.EOF",
			err:  io.EOF,
			want: true,
		},
		{
			name: "sarama ErrOffsetOutOfRange",
			err:  sarama.ErrOffsetOutOfRange,
			want: false,
		},
		{
			name: "generic error",
			err:  stderrors.New("boom"),
			want: false,
		},
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsTransientBrokerError(tt.err); got != tt.want {
				t.Errorf("IsTransientBrokerError() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestConsumeMessages_OffsetOutOfRange_ResetOff_PropagatesError(t *testing.T) {
	pc := &fakePartitionConsumer{}
	errCh := make(chan *sarama.ConsumerError, 1)
	errCh <- &sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       sarama.ErrOffsetOutOfRange,
	}
	pc.errors = errCh

	consumer := newOffsetConsumerForTest(1)
	consumer.consumerOptions.AutoResetOffsetOutOfRange = false

	result, err := consumer.consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestConsumeMessages_OffsetOutOfRange_ResetOn_ReturnsSentinel(t *testing.T) {
	pc := &fakePartitionConsumer{}
	errCh := make(chan *sarama.ConsumerError, 1)
	errCh <- &sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       sarama.ErrOffsetOutOfRange,
	}
	pc.errors = errCh

	consumer := newOffsetConsumerForTest(1)
	consumer.consumerOptions.AutoResetOffsetOutOfRange = true

	result, err := consumer.consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "offset out of range") {
		t.Errorf("expected sentinel error 'offset out of range', got: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestConsumeMessages_UnrelatedError_ResetOn_Propagates(t *testing.T) {
	pc := &fakePartitionConsumer{}
	errCh := make(chan *sarama.ConsumerError, 1)
	errCh <- &sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       stderrors.New("rebalance timeout"),
	}
	pc.errors = errCh

	consumer := newOffsetConsumerForTest(1)
	consumer.consumerOptions.AutoResetOffsetOutOfRange = true

	result, err := consumer.consumeMessages(context.Background(), pc)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "rebalance timeout") {
		t.Errorf("expected unrelated error to propagate, got: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestConsumerErrorHandler_HandleError_OffsetOutOfRange_ReturnsNonNil(t *testing.T) {
	handler := NewConsumerErrorHandler(NewMetrics())

	err := handler.HandleError(&sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       sarama.ErrOffsetOutOfRange,
	})

	if err == nil {
		t.Errorf("expected non-nil error, got nil")
	}
}

func buildAutoResetTestConsumer(
	topic Topic,
	partition Partition,
	stuckOffset Offset,
	outOfRangePC *fakePartitionConsumer,
	goodPC *fakePartitionConsumer,
	callCount *int32,
	offsets *[]int64,
) (*offsetConsumer, *fakeOffsetManager, *fakeMessageHandlerBatch) {
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(topic string, partition int32, offset int64) (sarama.PartitionConsumer, error) {
			atomic.AddInt32(callCount, 1)
			*offsets = append(*offsets, offset)
			if atomic.LoadInt32(callCount) == 1 {
				return outOfRangePC, nil
			}
			return goodPC, nil
		},
	}

	offsetManager := &fakeOffsetManager{
		nextOffset:     stuckOffset,
		fallbackOffset: OffsetOldest,
	}
	messageHandlerBatch := &fakeMessageHandlerBatch{}

	consumer := &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{
			client: &testSaramaClient{partitions: []int32{partition.Int32()}},
		},
		topic:               topic,
		offsetManager:       offsetManager,
		messageHandlerBatch: messageHandlerBatch,
		metrics:             &fakeMetricsConsumer{},
		batchSize:           BatchSize(10),
		logSampler:          &fakeLogSampler{},
		consumerOptions:     ConsumerOptions{AutoResetOffsetOutOfRange: true},
		skipper:             &fakeSkipper{},
		saramaConsumerFunc:  func(sarama.Client) (sarama.Consumer, error) { return fakeConsumer, nil },
		waiter:              &fakeWaiter{},
	}
	return consumer, offsetManager, messageHandlerBatch
}

func TestOffsetConsumerAutoResetOffsetOutOfRange(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	stuckOffset := Offset(100)

	outOfRangePC := &fakePartitionConsumer{
		errors: make(chan *sarama.ConsumerError, 10),
	}
	outOfRangePC.errors <- &sarama.ConsumerError{
		Topic:     topic.String(),
		Partition: partition.Int32(),
		Err:       sarama.ErrOffsetOutOfRange,
	}

	goodMsg := &sarama.ConsumerMessage{
		Topic:     topic.String(),
		Partition: partition.Int32(),
		Offset:    5,
	}
	goodPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}
	goodPC.messages <- goodMsg

	var callCount int32
	var offsets []int64
	consumer, offsetManager, messageHandlerBatch := buildAutoResetTestConsumer(
		topic, partition, stuckOffset, outOfRangePC, goodPC, &callCount, &offsets,
	)

	ctx, cancel := context.WithCancel(context.Background())
	var consumeErr error
	done := make(chan struct{})
	go func() {
		consumeErr = consumer.Consume(ctx)
		close(done)
	}()

	waitForCalls(&callCount, 2)
	cancel()
	<-done

	// (i) the recreated partition consumer was created at the fallback offset
	if len(offsets) != 2 {
		t.Errorf("expected 2 ConsumePartition calls, got %d: %v", len(offsets), offsets)
	}
	if offsets[0] != stuckOffset.Int64() {
		t.Errorf("expected first call at stuck offset %d, got %d", stuckOffset.Int64(), offsets[0])
	}
	if offsets[1] != OffsetOldest.Int64() {
		t.Errorf(
			"expected second call at fallback offset %d, got %d",
			OffsetOldest.Int64(),
			offsets[1],
		)
	}

	// (ii) the good message after the reset was delivered/processed
	if len(messageHandlerBatch.received) != 1 || len(messageHandlerBatch.received[0]) != 1 {
		t.Fatalf("expected 1 batch of 1 message received, got %v", messageHandlerBatch.received)
	}
	if messageHandlerBatch.received[0][0].Offset != goodMsg.Offset {
		t.Errorf(
			"expected received good message offset %d, got %d",
			goodMsg.Offset,
			messageHandlerBatch.received[0][0].Offset,
		)
	}

	// (iii) Consume did NOT return the offset error — it only ended on cancellation
	if !errors.Is(consumeErr, context.Canceled) {
		t.Errorf("expected Consume to end with context.Canceled, got: %v", consumeErr)
	}

	// (iv) ResetOffset was invoked with the fallback offset
	if atomic.LoadInt32(&offsetManager.resetOffsetCalled) != 1 {
		t.Errorf("expected ResetOffset called 1 time, got %d", offsetManager.resetOffsetCalled)
	}
	if offsetManager.resetOffsetOffset != OffsetOldest {
		t.Errorf(
			"expected ResetOffset with fallback offset %s, got %s",
			OffsetOldest,
			offsetManager.resetOffsetOffset,
		)
	}
}

func TestResetOnOffsetOutOfRange_ResetOffsetError(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	stuckOffset := Offset(100)

	oldPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			return oldPC, nil
		},
	}

	c := &offsetConsumer{
		topic: topic,
		offsetManager: &fakeOffsetManager{
			fallbackOffset: OffsetOldest,
			resetOffsetErr: stderrors.New("reset offset failed"),
		},
		metrics: &fakeMetricsConsumer{},
	}

	newPC, _, err := c.resetOnOffsetOutOfRange(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		stuckOffset,
	)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if newPC != nil {
		t.Errorf("expected nil newPC on error, got %v", newPC)
	}
	if !oldPC.isClosed() {
		t.Errorf("expected old partition consumer to be closed on error")
	}
}

func TestResetOnOffsetOutOfRange_CreatePartitionConsumerError(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	stuckOffset := Offset(100)
	fallbackOffset := OffsetOldest

	oldPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(topic string, partition int32, offset int64) (sarama.PartitionConsumer, error) {
			if offset == fallbackOffset.Int64() {
				return nil, stderrors.New("create partition consumer failed")
			}
			return oldPC, nil
		},
	}

	c := &offsetConsumer{
		topic: topic,
		offsetManager: &fakeOffsetManager{
			fallbackOffset: fallbackOffset,
		},
		metrics: &fakeMetricsConsumer{},
	}

	newPC, _, err := c.resetOnOffsetOutOfRange(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		stuckOffset,
	)

	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if newPC != nil {
		t.Errorf("expected nil newPC on error, got %v", newPC)
	}
	if !oldPC.isClosed() {
		t.Errorf("expected old partition consumer to be closed on error")
	}
}

func TestResetOnOffsetOutOfRange_LogsWarn(t *testing.T) {
	topic := Topic("test-topic")
	partition := Partition(0)
	stuckOffset := Offset(100)
	fallbackOffset := OffsetOldest

	oldPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}
	newPC := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 10),
	}
	fakeConsumer := &testSaramaConsumer{
		consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
			return newPC, nil
		},
	}

	c := &offsetConsumer{
		topic:         topic,
		offsetManager: &fakeOffsetManager{fallbackOffset: fallbackOffset},
		metrics:       &fakeMetricsConsumer{},
	}

	if err := flag.Set("logtostderr", "true"); err != nil {
		t.Fatalf("set logtostderr flag: %v", err)
	}
	defer func() {
		if err := flag.Set("logtostderr", "false"); err != nil {
			t.Errorf("reset logtostderr flag: %v", err)
		}
	}()

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("create pipe: %v", err)
	}
	old := os.Stderr
	os.Stderr = w

	_, _, resetErr := c.resetOnOffsetOutOfRange(
		context.Background(),
		fakeConsumer,
		oldPC,
		partition,
		stuckOffset,
	)

	os.Stderr = old
	w.Close()
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read captured stderr: %v", err)
	}

	if resetErr != nil {
		t.Fatalf("unexpected error: %v", resetErr)
	}

	captured := string(out)
	for _, want := range []string{
		topic.String(),
		partition.String(),
		stuckOffset.String(),
		fallbackOffset.String(),
	} {
		if !strings.Contains(captured, want) {
			t.Errorf("expected captured stderr to contain %q, got: %s", want, captured)
		}
	}
}

// transientMarker is the structural interface a downstream reporter uses to recognise
// transient broker-unreachable errors without importing this package's concrete type.
type transientMarker interface {
	Transient() bool
}

func hasTransientMarker(err error) bool {
	var marker transientMarker
	if !errors.As(err, &marker) {
		return false
	}
	return marker.Transient()
}

// newTransientTestConsumer builds an offsetConsumer with every field Consume dereferences
// before reaching the error handler set to a non-nil fake.
func newTransientTestConsumer(
	pc *fakePartitionConsumer,
	options ConsumerOptions,
) *offsetConsumer {
	return &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{
			client: &testSaramaClient{partitions: []int32{0}},
		},
		topic: Topic("test-topic"),
		offsetManager: &fakeOffsetManager{
			nextOffset:     Offset(100),
			fallbackOffset: OffsetOldest,
		},
		messageHandlerBatch: &fakeMessageHandlerBatch{},
		metrics:             &fakeMetricsConsumer{},
		batchSize:           BatchSize(10),
		logSampler:          &fakeLogSampler{},
		consumerOptions:     options,
		errorHandler:        NewConsumerErrorHandler(NewMetrics()),
		skipper:             &fakeSkipper{},
		saramaConsumerFunc: func(sarama.Client) (sarama.Consumer, error) {
			return &testSaramaConsumer{
				consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
					return pc, nil
				},
			}, nil
		},
		waiter: &fakeWaiter{},
	}
}

func newConsumerError(err error) *sarama.ConsumerError {
	return &sarama.ConsumerError{
		Topic:     "test-topic",
		Partition: 0,
		Err:       err,
	}
}

var (
	errTransientConnectionRefused = &net.OpError{
		Op:  "dial",
		Net: "tcp",
		Err: os.NewSyscallError("connect", syscall.ECONNREFUSED),
	}
	errTransientConnectionReset = &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: os.NewSyscallError("read", syscall.ECONNRESET),
	}
	errTransientBrokenPipe = &net.OpError{
		Op:  "write",
		Net: "tcp",
		Err: os.NewSyscallError("write", syscall.EPIPE),
	}
	errTransientIOTimeout = &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: os.ErrDeadlineExceeded,
	}
	errTransientConnectionTimedOut = &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: os.NewSyscallError("read", syscall.ETIMEDOUT),
	}
)

func TestConsume_TransientBrokerErrorSatisfiesMarker(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		transient bool
	}{
		{name: "io.EOF", err: io.EOF, transient: true},
		{name: "io.ErrUnexpectedEOF", err: io.ErrUnexpectedEOF, transient: true},
		{name: "connection refused", err: errTransientConnectionRefused, transient: true},
		{name: "connection reset", err: errTransientConnectionReset, transient: true},
		{name: "broken pipe", err: os.NewSyscallError("write", syscall.EPIPE), transient: true},
		{name: "broken pipe op error", err: errTransientBrokenPipe, transient: true},
		{name: "broker not available", err: sarama.ErrBrokerNotAvailable, transient: true},
		{name: "not leader for partition", err: sarama.ErrNotLeaderForPartition, transient: true},
		{
			name:      "unknown topic or partition",
			err:       sarama.ErrUnknownTopicOrPartition,
			transient: true,
		},
		{
			name:      "not coordinator for consumer",
			err:       sarama.ErrNotCoordinatorForConsumer,
			transient: true,
		},
		{name: "io timeout", err: errTransientIOTimeout, transient: true},
		{name: "connection timed out", err: errTransientConnectionTimedOut, transient: true},
		{name: "rebalance timeout", err: stderrors.New("rebalance timeout"), transient: false},
		{name: "auth failure", err: sarama.ErrSASLAuthenticationFailed, transient: false},
		{name: "offset out of range", err: sarama.ErrOffsetOutOfRange, transient: false},
		{
			name:      "corruption",
			err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
			transient: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pc := &fakePartitionConsumer{
				errors:   make(chan *sarama.ConsumerError, 1),
				messages: make(chan *sarama.ConsumerMessage, 1),
			}
			pc.errors <- newConsumerError(tt.err)

			consumer := newTransientTestConsumer(pc, ConsumerOptions{})

			returnedErr := consumer.Consume(context.Background())
			if returnedErr == nil {
				t.Fatalf("expected error, got nil")
			}
			for _, want := range []string{
				"parition consumer returns error",
				"consume failed",
			} {
				if !strings.Contains(returnedErr.Error(), want) {
					t.Errorf("expected returned error to contain %q, got: %v", want, returnedErr)
				}
			}
			if got := hasTransientMarker(returnedErr); got != tt.transient {
				t.Errorf(
					"hasTransientMarker() = %v, want %v (err: %v)",
					got,
					tt.transient,
					returnedErr,
				)
			}
			if !errors.Is(returnedErr, tt.err) {
				t.Errorf("expected returned error chain to still contain the cause %v", tt.err)
			}
		})
	}
}

// TestConsume_TransientBrokerError_InnerErrorCallSite exercises the inner-loop HandleError
// call site. Both channels are pre-filled, so the outer select randomly picks Errors() or
// Messages(); a one-sided marker would fail whenever the message is picked first and the
// inner select then sees the error. A fresh consumer and fake are used every iteration.
func TestConsume_TransientBrokerError_InnerErrorCallSite(t *testing.T) {
	const iterations = 50

	for i := 0; i < iterations; i++ {
		pc := &fakePartitionConsumer{
			errors:   make(chan *sarama.ConsumerError, 1),
			messages: make(chan *sarama.ConsumerMessage, 1),
		}
		pc.errors <- newConsumerError(io.EOF)
		pc.messages <- &sarama.ConsumerMessage{Topic: "test-topic", Partition: 0, Offset: 100}

		consumer := newTransientTestConsumer(pc, ConsumerOptions{})

		returnedErr := consumer.Consume(context.Background())
		if returnedErr == nil {
			t.Fatalf("iteration %d: expected error, got nil", i)
		}
		if !hasTransientMarker(returnedErr) {
			t.Fatalf(
				"iteration %d: expected transient marker on returned error: %v",
				i,
				returnedErr,
			)
		}
	}
}

func TestNextExpectedOffset(t *testing.T) {
	tests := []struct {
		name           string
		creationOffset Offset
		messages       []*sarama.ConsumerMessage
		want           Offset
	}{
		{
			name:           "no messages uses creation offset",
			creationOffset: Offset(100),
			messages:       nil,
			want:           Offset(100),
		},
		{
			name:           "one message uses offset plus one",
			creationOffset: Offset(100),
			messages: []*sarama.ConsumerMessage{
				{Topic: "t", Partition: 0, Offset: 105},
			},
			want: Offset(106),
		},
		{
			name:           "several messages uses last offset plus one",
			creationOffset: Offset(100),
			messages: []*sarama.ConsumerMessage{
				{Topic: "t", Partition: 0, Offset: 105},
				{Topic: "t", Partition: 0, Offset: 106},
			},
			want: Offset(107),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := nextExpectedOffset(tt.creationOffset, tt.messages)
			if got != tt.want {
				t.Errorf("nextExpectedOffset() = %d, want %d", got, tt.want)
			}
		})
	}
}

func newDecodeErrorTestConsumer(
	topic Topic,
	offsetManager *fakeOffsetManager,
	handler *fakeMessageHandlerBatch,
	pc *fakePartitionConsumer,
) *offsetConsumer {
	return &offsetConsumer{
		saramaClientProvider: &testSaramaClientProvider{
			client: &testSaramaClient{partitions: []int32{0}},
		},
		topic:               topic,
		offsetManager:       offsetManager,
		messageHandlerBatch: handler,
		metrics:             &fakeMetricsConsumer{},
		batchSize:           BatchSize(1),
		logSampler:          &fakeLogSampler{},
		waiter:              &fakeWaiter{},
		consumerOptions:     ConsumerOptions{},
		errorHandler:        NewConsumerErrorHandler(NewMetrics()),
		skipper:             &fakeSkipper{},
		saramaConsumerFunc: func(sarama.Client) (sarama.Consumer, error) {
			return &testSaramaConsumer{
				consumePartitionFn: func(string, int32, int64) (sarama.PartitionConsumer, error) {
					return pc, nil
				},
			}, nil
		},
	}
}

func TestConsume_DecodeErrorCarriesCreationOffset(t *testing.T) {
	topic := Topic("test-topic")
	errCh := make(chan *sarama.ConsumerError, 1)
	errCh <- &sarama.ConsumerError{
		Topic:     topic.String(),
		Partition: 0,
		Err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
	}
	pc := &fakePartitionConsumer{
		messages: make(chan *sarama.ConsumerMessage, 1),
		errors:   errCh,
	}
	consumer := newDecodeErrorTestConsumer(
		topic,
		&fakeOffsetManager{nextOffset: Offset(1000), fallbackOffset: OffsetOldest},
		&fakeMessageHandlerBatch{},
		pc,
	)

	err := consumer.Consume(context.Background())
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if got := errors.DataFromError(err)["offset"]; got != int64(1000) {
		t.Errorf("offset context data = %v, want %d", got, int64(1000))
	}
	for _, want := range []string{
		"parition consumer returns error",
		"consume failed",
		"run failed",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("expected returned error to contain %q, got: %v", want, err)
		}
	}
}

func TestConsume_DecodeErrorCarriesLastDeliveredOffsetPlusOne(t *testing.T) {
	topic := Topic("test-topic")
	msgCh := make(chan *sarama.ConsumerMessage, 1)
	msgCh <- &sarama.ConsumerMessage{Topic: topic.String(), Partition: 0, Offset: 105}
	errCh := make(chan *sarama.ConsumerError, 1)
	pc := &fakePartitionConsumer{messages: msgCh, errors: errCh}
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for len(msgCh) > 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		errCh <- &sarama.ConsumerError{
			Topic:     topic.String(),
			Partition: 0,
			Err:       sarama.PacketDecodingError{Info: "CRC mismatch"},
		}
	}()
	offsetManager := &fakeOffsetManager{nextOffset: Offset(100), fallbackOffset: OffsetOldest}
	handler := &fakeMessageHandlerBatch{}
	consumer := newDecodeErrorTestConsumer(topic, offsetManager, handler, pc)

	err := consumer.Consume(context.Background())
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if len(handler.received) != 1 {
		t.Fatalf("expected 1 handled batch before the error, got %d", len(handler.received))
	}
	if offsetManager.markOffsetOffset != Offset(106) {
		t.Errorf("marked offset = %d, want %d", offsetManager.markOffsetOffset, Offset(106))
	}
	if got := errors.DataFromError(err)["offset"]; got != int64(106) {
		t.Errorf("offset context data = %v, want %d", got, int64(106))
	}
}
