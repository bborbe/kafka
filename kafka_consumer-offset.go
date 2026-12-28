// Copyright (c) 2023 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"context"
	stderrors "errors"
	"io"
	"net"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/bborbe/errors"
	"github.com/bborbe/log"
	"github.com/bborbe/run"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

// ConsumerOptions configures optional parameters for offset consumers.
type ConsumerOptions struct {
	TargetLag                 int64
	Delay                     libtime.Duration
	SkipCorruptBatches        bool
	AutoResetOffsetOutOfRange bool
}

// WithSkipCorruptBatches enables skipping corrupt record batches (CRC decode failures) and resuming at the next healthy offset.
func WithSkipCorruptBatches(skip bool) func(*ConsumerOptions) {
	return func(o *ConsumerOptions) {
		o.SkipCorruptBatches = skip
	}
}

// WithAutoResetOffsetOutOfRange enables self-healing when the stored offset is outside the
// broker's retained range: the consumer resets to the fallback offset and resumes instead of erroring.
func WithAutoResetOffsetOutOfRange(reset bool) func(*ConsumerOptions) {
	return func(o *ConsumerOptions) {
		o.AutoResetOffsetOutOfRange = reset
	}
}

// IsCorruptionError reports whether err indicates Kafka message corruption (CRC mismatch / decode failure).
func IsCorruptionError(err error) bool {
	if err == nil {
		return false
	}
	var packetErr sarama.PacketDecodingError
	if errors.As(err, &packetErr) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "CRC") ||
		strings.Contains(msg, "CorruptRecord") ||
		strings.Contains(msg, "message contents does not match")
}

// IsOffsetOutOfRange reports whether err indicates a Kafka offset-out-of-range condition.
func IsOffsetOutOfRange(err error) bool {
	if err == nil {
		return false
	}
	if errors.Cause(err) == sarama.ErrOffsetOutOfRange {
		return true
	}
	if kerr, ok := errors.Cause(err).(sarama.KError); ok && kerr == sarama.ErrOffsetOutOfRange {
		return true
	}
	return strings.Contains(err.Error(), OutOfRangeErrorMessage)
}

// IsTransientBrokerError reports whether err's wrapped cause is a transient
// broker-unreachable condition: an unexpected stream end, a refused, reset, or broken-pipe
// connection, a network timeout, an unavailable broker, not the leader for this partition,
// unknown topic or partition, or a consumer group not coordinated by this broker. These
// errors are expected during broker restarts and failover and do not require operator
// attention.
func IsTransientBrokerError(err error) bool {
	if err == nil {
		return false
	}
	cause := errors.Cause(err)
	var netErr net.Error
	if errors.As(cause, &netErr) && netErr.Timeout() {
		return true
	}
	return errors.Is(cause, io.EOF) ||
		errors.Is(cause, io.ErrUnexpectedEOF) ||
		errors.Is(cause, syscall.ECONNREFUSED) ||
		errors.Is(cause, syscall.ECONNRESET) ||
		errors.Is(cause, syscall.EPIPE) ||
		errors.Is(cause, sarama.ErrBrokerNotAvailable) ||
		errors.Is(cause, sarama.ErrNotLeaderForPartition) ||
		errors.Is(cause, sarama.ErrUnknownTopicOrPartition) ||
		errors.Is(cause, sarama.ErrNotCoordinatorForConsumer)
}

// transientError marks an error as transient while keeping its cause reachable through Unwrap.
type transientError struct {
	err error
}

// Error implements the error interface.
func (t *transientError) Error() string {
	return t.err.Error()
}

// Unwrap returns the original error so errors.Is / errors.As still reach the cause.
func (t *transientError) Unwrap() error {
	return t.err
}

// Transient reports that this error is a transient broker-unreachable condition.
func (t *transientError) Transient() bool {
	return true
}

// handleConsumerError passes err to the configured error handler and marks transient
// broker-unreachable errors. Both consumeMessages call sites go through this helper so the
// classification cannot be applied to one path but not the other.
func (c *offsetConsumer) handleConsumerError(err *sarama.ConsumerError) error {
	handledErr := c.errorHandler.HandleError(err)
	if handledErr == nil {
		return nil
	}
	if IsTransientBrokerError(handledErr) {
		return &transientError{err: handledErr}
	}
	return handledErr
}

// corruptionSkipper handles finding the next healthy offset after detecting corruption.
type corruptionSkipper interface {
	FindNextHealthyOffset(
		ctx context.Context,
		consumer sarama.Consumer,
		topic Topic,
		partition Partition,
		corruptOffset Offset,
		maxOffset int64,
	) (Offset, error)
}

// errSkipCorruptBatch is a sentinel error indicating a corrupt batch was detected and skipped.
var errSkipCorruptBatch = stderrors.New("skip corrupt batch")

// errOffsetOutOfRange is a sentinel error indicating the stored offset is outside the broker's retained range.
var errOffsetOutOfRange = stderrors.New("offset out of range")

// errPartitionConsumerClosed is a sentinel error indicating the partition consumer's channels
// closed, which is normal sarama teardown (rebalance, connection drop, client close).
var errPartitionConsumerClosed = stderrors.New("partition consumer closed")

// maxConsecutivePartitionConsumerRecoveries bounds how many times a partition consumer is
// recreated after a closed channel without a successful batch in between.
const maxConsecutivePartitionConsumerRecoveries = 3

const probeTimeout = 5 * time.Second

// offsetDataKey is the error-context-data key carrying the offset a consumer error occurred at.
const offsetDataKey = "offset"

// defaultCorruptionSkipper implements corruptionSkipper using exponential probe + binary search.
type defaultCorruptionSkipper struct{}

// FindNextHealthyOffset finds the first good offset after the corrupt range using exponential probe + binary search.
func (s *defaultCorruptionSkipper) FindNextHealthyOffset(
	ctx context.Context,
	consumer sarama.Consumer,
	topic Topic,
	partition Partition,
	corruptOffset Offset,
	maxOffset int64,
) (Offset, error) {
	jumps := []int64{10, 100, 1000, 10000, 100000}

	for _, jump := range jumps {
		candidate := corruptOffset.Int64() + jump
		if candidate >= maxOffset {
			return Offset(-1), nil
		}
		good, err := s.isOffsetGood(ctx, consumer, topic, partition, Offset(candidate))
		if err != nil {
			return Offset(-1), err
		}
		if good {
			result, err := s.binarySearchEndOfCorruption(
				ctx,
				corruptOffset.Int64(),
				candidate,
				consumer,
				topic,
				partition,
			)
			if err != nil {
				return Offset(-1), err
			}
			return Offset(result), nil
		}
	}

	return Offset(-1), nil
}

func (s *defaultCorruptionSkipper) binarySearchEndOfCorruption(
	ctx context.Context,
	corruptOffset int64,
	goodOffset int64,
	consumer sarama.Consumer,
	topic Topic,
	partition Partition,
) (int64, error) {
	low := corruptOffset + 1
	high := goodOffset

	for low < high {
		mid := (low + high) / 2
		good, err := s.isOffsetGood(ctx, consumer, topic, partition, Offset(mid))
		if err != nil || !good {
			low = mid + 1
		} else {
			high = mid
		}
	}
	good, err := s.isOffsetGood(ctx, consumer, topic, partition, Offset(low))
	if err != nil {
		return -1, err
	}
	if !good {
		return -1, nil
	}
	return low, nil
}

func (s *defaultCorruptionSkipper) isOffsetGood(
	ctx context.Context,
	consumer sarama.Consumer,
	topic Topic,
	partition Partition,
	offset Offset,
) (bool, error) {
	pc, err := consumer.ConsumePartition(topic.String(), partition.Int32(), offset.Int64())
	if err != nil {
		if IsCorruptionError(err) {
			return false, nil
		}
		return false, err
	}
	defer pc.Close()

	timer := time.NewTimer(probeTimeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
		return false, nil
	case msg, ok := <-pc.Messages():
		if !ok {
			return false, nil
		}
		_ = msg
		return true, nil
	case err, ok := <-pc.Errors():
		if !ok {
			return false, nil
		}
		if IsCorruptionError(err.Err) {
			return false, nil
		}
		return false, err.Err
	}
}

// NewOffsetConsumer creates a new offset-based consumer that processes messages one at a time.
func NewOffsetConsumer(
	saramaClient sarama.Client,
	topic Topic,
	offsetManager OffsetManager,
	messageHandler MessageHandler,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	saramaClientProvider := NewSaramaClientProviderExisting(saramaClient)
	return NewOffsetConsumerWithProvider(
		saramaClientProvider,
		topic,
		offsetManager,
		messageHandler,
		logSamplerFactory,
		options...,
	)
}

// NewOffsetConsumerWithProvider creates a new offset-based consumer that processes messages one at a time.
func NewOffsetConsumerWithProvider(
	saramaClientProvider SaramaClientProvider,
	topic Topic,
	offsetManager OffsetManager,
	messageHandler MessageHandler,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	return NewOffsetConsumerBatchWithProvider(
		saramaClientProvider,
		topic,
		offsetManager,
		NewMessageHandlerBatch(messageHandler),
		1,
		logSamplerFactory,
		options...,
	)
}

// NewOffsetConsumerBatch creates a new offset-based consumer that processes messages in batches.
func NewOffsetConsumerBatch(
	saramaClient sarama.Client,
	topic Topic,
	offsetManager OffsetManager,
	messageHandlerBatch MessageHandlerBatch,
	batchSize BatchSize,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	saramaClientProvider := NewSaramaClientProviderExisting(saramaClient)
	return NewOffsetConsumerBatchWithProvider(
		saramaClientProvider,
		topic,
		offsetManager,
		messageHandlerBatch,
		batchSize,
		logSamplerFactory,
		options...,
	)
}

// NewOffsetConsumerBatchWithProvider creates a new offset-based consumer that processes messages in batches.
func NewOffsetConsumerBatchWithProvider(
	saramaClientProvider SaramaClientProvider,
	topic Topic,
	offsetManager OffsetManager,
	messageHandlerBatch MessageHandlerBatch,
	batchSize BatchSize,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	consumerOptions := ConsumerOptions{
		TargetLag: 0,
		Delay:     0,
	}
	for _, option := range options {
		option(&consumerOptions)
	}
	return &offsetConsumer{
		batchSize:            batchSize,
		saramaClientProvider: saramaClientProvider,
		offsetManager:        offsetManager,
		messageHandlerBatch:  messageHandlerBatch,
		topic:                topic,
		logSampler:           logSamplerFactory.Sampler(),
		consumerOptions:      consumerOptions,
		waiter:               libtime.NewWaiterDuration(),
		metrics:              NewMetrics(),
		errorHandler: NewConsumerErrorHandler(
			NewMetrics(),
		),
		skipper:            &defaultCorruptionSkipper{},
		saramaConsumerFunc: sarama.NewConsumerFromClient,
	}
}

type offsetConsumer struct {
	saramaClientProvider SaramaClientProvider
	topic                Topic
	offsetManager        OffsetManager
	messageHandlerBatch  MessageHandlerBatch
	batchSize            BatchSize
	logSampler           log.Sampler
	metrics              interface {
		MetricsConsumer
		MetricsPartitionConsumer
	}
	waiter             libtime.WaiterDuration
	consumerOptions    ConsumerOptions
	errorHandler       ConsumerErrorHandler
	skipper            corruptionSkipper
	saramaConsumerFunc func(sarama.Client) (sarama.Consumer, error)
}

//nolint:gocognit,funlen // Complex consumer logic, refactoring would reduce readability
func (c *offsetConsumer) Consume(ctx context.Context) error {
	saramaClient, err := c.saramaClientProvider.Client(ctx)
	if err != nil {
		return errors.Wrapf(ctx, err, "get saramaClient from saramaClientProvider failed")
	}

	consumerFromClient, err := c.saramaConsumerFunc(saramaClient)
	if err != nil {
		return errors.Wrapf(ctx, err, "create consumer failed")
	}
	defer consumerFromClient.Close()

	partitions, err := saramaClient.Partitions(c.topic.String())
	if err != nil {
		return errors.Wrapf(ctx, err, "get partition for topic %s failed", c.topic)
	}

	glog.V(2).
		Infof("consume topic %s with %d partitions %+v started", c.topic, len(partitions), c.consumerOptions)

	runs := make([]run.Func, 0, len(partitions))
	for _, partition := range partitions {
		runs = append(runs, func(ctx context.Context) error {

			nextOffset, err := c.offsetManager.NextOffset(ctx, c.topic, Partition(partition))
			if err != nil {
				return errors.Wrapf(
					ctx,
					err,
					"get next offset  topic(%s) with partition(%d) failed",
					c.topic,
					Partition(partition),
				)
			}

			glog.V(2).
				Infof("consume topic(%s) with partition(%d) and offset(%s) started", c.topic, partition, nextOffset)
			consumePartition, err := CreatePartitionConsumer(
				ctx,
				consumerFromClient,
				c.metrics,
				c.topic,
				Partition(partition),
				c.offsetManager.FallbackOffset(),
				nextOffset,
			)
			if err != nil {
				return errors.Wrapf(
					ctx,
					err,
					"create partition consumer for topic(%s) with partition(%d) and offset(%s) failed",
					c.topic,
					partition,
					nextOffset,
				)
			}
			// Close whichever consumer is current when this partition run exits. recoverFromConsumeError
			// replaces consumePartition, so closing the receiver captured at defer time would leak the
			// replacement. Closing an already-closed sarama partition consumer is safe.
			defer func() {
				if err := consumePartition.Close(); err != nil {
					glog.V(4).Infof("closing partition consumer returned error: %v", err)
				}
			}()
			// consecutiveClosedRecoveries is local to this partition run: every partition counts its
			// own attempts, and a successful batch resets the counter.
			consecutiveClosedRecoveries := 0
			for {
				messages, err := c.consumeMessages(ctx, consumePartition)
				if err != nil {
					offsetCtx := errors.AddToContext(
						ctx,
						offsetDataKey,
						nextExpectedOffset(nextOffset, messages).Int64(),
					)
					if errors.Is(err, errPartitionConsumerClosed) {
						consecutiveClosedRecoveries++
					}
					newPC, newOff, handled, recoverErr := c.recoverFromConsumeError(
						offsetCtx,
						saramaClient,
						consumerFromClient,
						consumePartition,
						Partition(partition),
						nextOffset,
						consecutiveClosedRecoveries,
						err,
					)
					if recoverErr != nil {
						return recoverErr
					}
					if handled {
						consumePartition = newPC
						nextOffset = newOff
						continue
					}
					return errors.Wrapf(offsetCtx, err, "consume failed")
				}
				msg := messages[len(messages)-1]
				glog.V(4).
					Infof("consume %d messages in topic %s with offset %d partition %d started", len(messages), msg.Topic, msg.Offset, msg.Partition)

				highWaterMarketOffset := consumePartition.HighWaterMarkOffset()
				lag := highWaterMarketOffset - msg.Offset

				c.metrics.CurrentOffset(c.topic, Partition(partition), Offset(msg.Offset))
				c.metrics.HighWaterMarkOffset(
					c.topic,
					Partition(partition),
					Offset(highWaterMarketOffset),
				)

				if err := c.messageHandlerBatch.ConsumeMessages(ctx, messages); err != nil {
					return errors.Wrapf(ctx, err, "consume message failed")
				}
				consecutiveClosedRecoveries = 0
				nextOffset = Offset(msg.Offset + 1)
				if err := c.offsetManager.MarkOffset(ctx, c.topic, Partition(partition), Offset(nextOffset)); err != nil {
					return errors.Wrapf(ctx, err, "mark offset failed")
				}

				// wait if lag is low, this allow batch consumer get more messages next time
				if lag < c.consumerOptions.TargetLag && c.consumerOptions.TargetLag > 0 &&
					c.consumerOptions.Delay > 0 {
					glog.V(4).
						Infof("topic(%s) partition(%d) lag(%d) < targetLag(%d) => wait for %v", c.topic, partition, lag, c.consumerOptions.TargetLag, c.consumerOptions.Delay)
					if err := c.waiter.Wait(ctx, c.consumerOptions.Delay); err != nil {
						return errors.Wrapf(
							ctx,
							err,
							"topic(%s) partition(%d) wait for %v failed",
							c.topic,
							partition,
							c.consumerOptions.Delay,
						)
					}
					glog.V(4).
						Infof("topic(%s) partition(%d) wait for %v completed", c.topic, partition, c.consumerOptions.Delay)
				}

				if c.logSampler.IsSample() {
					glog.V(2).
						Infof("consume %d messages in topic(%s), partition(%d) and offset(%d) completed (highwatermark: %d lag: %d) (sample)",
							len(messages),
							msg.Topic,
							msg.Partition,
							msg.Offset,
							highWaterMarketOffset,
							lag,
						)
				}
			}
		})
	}

	if err := run.CancelOnFirstError(ctx, runs...); err != nil {
		return errors.Wrapf(ctx, err, "run failed")
	}
	glog.V(2).Infof("consume topic(%s) with %d partitions completed", c.topic, len(partitions))
	return nil
}

// consume
//
//nolint:gocognit // Channel-close detection adds branches; refactoring would reduce readability
func (c *offsetConsumer) consumeMessages(
	ctx context.Context,
	consumePartition sarama.PartitionConsumer,
) ([]*sarama.ConsumerMessage, error) {
	var result []*sarama.ConsumerMessage

	select {
	case <-ctx.Done():
		return result, ctx.Err()
	case err, ok := <-consumePartition.Errors():
		if !ok {
			return result, errPartitionConsumerClosed
		}
		if c.consumerOptions.SkipCorruptBatches && IsCorruptionError(err.Err) {
			if len(result) > 0 {
				return result, nil
			}
			return nil, errSkipCorruptBatch
		}
		if c.consumerOptions.AutoResetOffsetOutOfRange && IsOffsetOutOfRange(err.Err) {
			if len(result) > 0 {
				return result, nil
			}
			return nil, errOffsetOutOfRange
		}
		if err := c.handleConsumerError(err); err != nil {
			return result, errors.Wrapf(ctx, err, "parition consumer returns error")
		}
	case msg, ok := <-consumePartition.Messages():
		if !ok {
			return result, errPartitionConsumerClosed
		}
		result = append(result, msg)
	}

	for {
		if len(result) == c.batchSize.Int() {
			glog.V(4).Infof("reached batch size => return %d messages", len(result))
			return result, nil
		}
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case err, ok := <-consumePartition.Errors():
			if !ok {
				return result, errPartitionConsumerClosed
			}
			if c.consumerOptions.SkipCorruptBatches && IsCorruptionError(err.Err) {
				if len(result) > 0 {
					return result, nil
				}
				return nil, errSkipCorruptBatch
			}
			if c.consumerOptions.AutoResetOffsetOutOfRange && IsOffsetOutOfRange(err.Err) {
				if len(result) > 0 {
					return result, nil
				}
				return nil, errOffsetOutOfRange
			}
			if err := c.handleConsumerError(err); err != nil {
				return result, errors.Wrapf(ctx, err, "parition consumer returns error")
			}
		case msg, ok := <-consumePartition.Messages():
			if !ok {
				return result, errPartitionConsumerClosed
			}
			result = append(result, msg)
		default:
			glog.V(4).Infof("no more messages => return %d messages", len(result))
			return result, nil
		}
	}
}

// nextExpectedOffset returns the offset the partition consumer will read next: the last delivered
// message's offset plus one when a message was delivered, otherwise the offset the partition
// consumer was created at.
func nextExpectedOffset(
	creationOffset Offset,
	messages []*sarama.ConsumerMessage,
) Offset {
	if len(messages) > 0 {
		return Offset(messages[len(messages)-1].Offset + 1)
	}
	return creationOffset
}

// skipAndAdvance closes the current partition consumer, finds the next healthy offset, and recreates
// the consumer at that offset. The old partition consumer is always closed when the function returns,
// on success and on error, because sarama allows only one open consumer per topic/partition.
func (c *offsetConsumer) skipAndAdvance(
	ctx context.Context,
	consumer sarama.Consumer,
	oldPartitionConsumer sarama.PartitionConsumer,
	partition Partition,
	corruptOffset Offset,
) (sarama.PartitionConsumer, Offset, error) {
	highWaterMark := oldPartitionConsumer.HighWaterMarkOffset()

	glog.V(1).Infof(
		"detected corrupt batch at offset %s in topic %s partition %d, searching for next healthy offset",
		corruptOffset,
		c.topic,
		partition,
	)

	if err := oldPartitionConsumer.Close(); err != nil {
		glog.V(4).Infof("closing old partition consumer returned error: %v", err)
	}

	newOffset, err := c.skipper.FindNextHealthyOffset(
		ctx,
		consumer,
		c.topic,
		partition,
		corruptOffset,
		highWaterMark,
	)
	if err != nil {
		return nil, Offset(0), errors.Wrapf(ctx, err, "find next healthy offset failed")
	}

	if newOffset < 0 {
		glog.V(1).Infof(
			"corrupt range extends to end of partition %s (topic %s, partition %d), resuming at high water mark %d",
			c.topic,
			partition,
			highWaterMark,
		)
		newOffset = Offset(highWaterMark)
	}

	// Persist the resume position before recreating the consumer so a consumer backed by a
	// durable offset store resumes past the corrupt range after a restart. MarkOffset records
	// the offset of the next message to read, which is exactly newOffset.
	if err := c.offsetManager.MarkOffset(ctx, c.topic, partition, newOffset); err != nil {
		return nil, Offset(0), errors.Wrapf(ctx, err, "mark skipped offset failed")
	}

	newPC, err := CreatePartitionConsumer(
		ctx,
		consumer,
		c.metrics,
		c.topic,
		partition,
		c.offsetManager.FallbackOffset(),
		newOffset,
	)
	if err != nil {
		return nil, Offset(
				0,
			), errors.Wrapf(
				ctx,
				err,
				"create partition consumer at offset %s failed",
				newOffset,
			)
	}

	c.metrics.CorruptBatchSkippedCounterInc(c.topic, partition)

	glog.V(1).Infof(
		"skipped corrupt batch in topic %s partition %d: range %s -> %s",
		c.topic,
		partition,
		corruptOffset,
		newOffset,
	)
	return newPC, newOffset, nil
}

// recoverFromConsumeError handles recoverable consume errors (closed partition consumer, skip
// corrupt batches, or reset on offset-out-of-range) by recreating the partition consumer. It
// returns the recreated consumer, the next offset to read, whether the error was handled, and any
// error from the recovery itself. attempt is the consecutive closed-channel recovery count.
func (c *offsetConsumer) recoverFromConsumeError(
	ctx context.Context,
	client sarama.Client,
	consumer sarama.Consumer,
	consumePartition sarama.PartitionConsumer,
	partition Partition,
	nextOffset Offset,
	attempt int,
	err error,
) (sarama.PartitionConsumer, Offset, bool, error) {
	if errors.Is(err, errPartitionConsumerClosed) {
		if client.Closed() || attempt > maxConsecutivePartitionConsumerRecoveries {
			return nil, Offset(0), false, nil
		}
		glog.Warningf(
			"partition consumer closed in topic(%s) partition(%d) at offset %s, recreating consumer (attempt %d)",
			c.topic,
			partition,
			nextOffset,
			attempt,
		)
		if closeErr := consumePartition.Close(); closeErr != nil {
			glog.V(4).Infof("closing old partition consumer returned error: %v", closeErr)
		}
		newPC, createErr := CreatePartitionConsumer(
			ctx,
			consumer,
			c.metrics,
			c.topic,
			partition,
			c.offsetManager.FallbackOffset(),
			nextOffset,
		)
		if createErr != nil {
			return nil, Offset(0), false, errors.Wrapf(
				ctx,
				createErr,
				"create partition consumer at offset %s failed",
				nextOffset,
			)
		}
		return newPC, nextOffset, true, nil
	}
	if c.consumerOptions.SkipCorruptBatches && errors.Is(err, errSkipCorruptBatch) {
		newPC, newOff, skipErr := c.skipAndAdvance(
			ctx,
			consumer,
			consumePartition,
			partition,
			nextOffset,
		)
		if skipErr != nil {
			return nil, Offset(0), false, errors.Wrapf(ctx, skipErr, "skip and advance failed")
		}
		return newPC, newOff, true, nil
	}
	if c.consumerOptions.AutoResetOffsetOutOfRange && errors.Is(err, errOffsetOutOfRange) {
		newPC, newOff, resetErr := c.resetOnOffsetOutOfRange(
			ctx,
			consumer,
			consumePartition,
			partition,
			nextOffset,
		)
		if resetErr != nil {
			return nil, Offset(
					0,
				), false, errors.Wrapf(
					ctx,
					resetErr,
					"reset offset out of range failed",
				)
		}
		return newPC, newOff, true, nil
	}
	return nil, Offset(0), false, nil
}

// resetOnOffsetOutOfRange resets the stored offset to the fallback offset and recreates the partition
// consumer at the fallback offset so the read position advances past the stuck offset. It must not be
// implemented by swallowing the error in the error handler — that would leave the partition consumer
// stuck at the invalid offset forever. The old partition consumer is always closed when the function
// returns, on success and on error, because sarama allows only one open consumer per topic/partition.
func (c *offsetConsumer) resetOnOffsetOutOfRange(
	ctx context.Context,
	consumer sarama.Consumer,
	oldPartitionConsumer sarama.PartitionConsumer,
	partition Partition,
	stuckOffset Offset,
) (sarama.PartitionConsumer, Offset, error) {
	fallbackOffset := c.offsetManager.FallbackOffset()
	glog.Warningf(
		"reset offset out of range in topic(%s) partition(%d): offset %s -> fallback %s",
		c.topic,
		partition,
		stuckOffset,
		fallbackOffset,
	)
	if err := oldPartitionConsumer.Close(); err != nil {
		glog.V(4).Infof("closing old partition consumer returned error: %v", err)
	}
	if err := c.offsetManager.ResetOffset(ctx, c.topic, partition, fallbackOffset); err != nil {
		return nil, Offset(
				0,
			), errors.Wrapf(
				ctx,
				err,
				"reset offset to fallback %s failed",
				fallbackOffset,
			)
	}
	newPC, err := CreatePartitionConsumer(
		ctx,
		consumer,
		c.metrics,
		c.topic,
		partition,
		fallbackOffset,
		fallbackOffset,
	)
	if err != nil {
		return nil, Offset(
				0,
			), errors.Wrapf(
				ctx,
				err,
				"create partition consumer at fallback offset %s failed",
				fallbackOffset,
			)
	}
	return newPC, fallbackOffset, nil
}
