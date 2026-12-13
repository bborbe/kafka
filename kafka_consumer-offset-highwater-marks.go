// Copyright (c) 2023 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"context"

	"github.com/IBM/sarama"
	"github.com/bborbe/errors"
	"github.com/bborbe/log"
	"github.com/bborbe/run"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

// highWaterMarksMaxAttempts bounds how many times the startup high-water-mark lookup is attempted.
const highWaterMarksMaxAttempts = 6

// highWaterMarksRetryBaseDelay is the wait before the second attempt; it doubles each retry.
const highWaterMarksRetryBaseDelay = 500 * libtime.Millisecond

// highWaterMarksRetryMaxDelay caps the per-attempt backoff.
const highWaterMarksRetryMaxDelay = 5 * libtime.Second

// NewOffsetConsumerHighwaterMarks creates a consumer that processes messages up to high watermarks.
func NewOffsetConsumerHighwaterMarks(
	saramaClient sarama.Client,
	topic Topic,
	offsetManager OffsetManager,
	messageHandler MessageHandler,
	trigger run.Fire,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	return NewOffsetConsumerHighwaterMarksBatch(
		saramaClient,
		topic,
		offsetManager,
		NewMessageHandlerBatch(messageHandler),
		1,
		trigger,
		logSamplerFactory,
		options...,
	)
}

// NewOffsetConsumerHighwaterMarksWithProvider creates a consumer that processes messages up to high watermarks.
func NewOffsetConsumerHighwaterMarksWithProvider(
	saramaClientProvider SaramaClientProvider,
	topic Topic,
	offsetManager OffsetManager,
	messageHandler MessageHandler,
	trigger run.Fire,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	return NewOffsetConsumerHighwaterMarksBatchWithProvider(
		saramaClientProvider,
		topic,
		offsetManager,
		NewMessageHandlerBatch(messageHandler),
		1,
		trigger,
		logSamplerFactory,
		options...,
	)
}

// NewOffsetConsumerHighwaterMarksBatch creates a batch consumer that processes messages up to high watermarks.
func NewOffsetConsumerHighwaterMarksBatch(
	saramaClient sarama.Client,
	topic Topic,
	offsetManager OffsetManager,
	messageHandlerBatch MessageHandlerBatch,
	batchSize BatchSize,
	trigger run.Fire,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	return NewOffsetConsumerHighwaterMarksBatchWithProvider(
		NewSaramaClientProviderExisting(saramaClient),
		topic,
		offsetManager,
		messageHandlerBatch,
		batchSize,
		trigger,
		logSamplerFactory,
		options...,
	)
}

// NewOffsetConsumerHighwaterMarksBatchWithProvider creates a batch consumer that processes messages up to high watermarks.
func NewOffsetConsumerHighwaterMarksBatchWithProvider(
	saramaClientProvider SaramaClientProvider,
	topic Topic,
	offsetManager OffsetManager,
	messageHandlerBatch MessageHandlerBatch,
	batchSize BatchSize,
	trigger run.Fire,
	logSamplerFactory log.SamplerFactory,
	options ...func(*ConsumerOptions),
) Consumer {
	return ConsumerFunc(func(ctx context.Context) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		saramaClient, err := saramaClientProvider.Client(ctx)
		if err != nil {
			return errors.Wrapf(ctx, err, "get saramaClient from saramaClientProvider failed")
		}

		triggerOffsets, err := createTriggerOffsets(ctx, saramaClient, topic, offsetManager)
		if err != nil {
			return errors.Wrapf(ctx, err, "create trigger offsets failed")
		}
		glog.V(2).Infof("trigger offsets %+v for %s", triggerOffsets, topic)

		return NewOffsetConsumerBatch(
			saramaClient,
			topic,
			offsetManager,
			MessageHandlerBatchList{
				messageHandlerBatch,
				NewMessageHandlerBatch(
					NewOffsetTriggerMessageHandler(triggerOffsets, topic, trigger),
				),
			},
			batchSize,
			logSamplerFactory,
			options...,
		).Consume(ctx)
	})
}

// createTriggerOffsets creates a map of offsets to trigger processing based on highwater marks.
func createTriggerOffsets(
	ctx context.Context,
	saramaClient sarama.Client,
	topic Topic,
	offsetManager OffsetManager,
) (map[Partition]Offset, error) {
	currentHighWaterMarks, err := highWaterMarksWithRetry(
		ctx,
		saramaClient,
		topic,
		libtime.NewWaiterDuration(),
	)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "get highwater marks failed")
	}
	glog.V(2).Infof("current highwater mark offsets of topic %s: %+v", topic, currentHighWaterMarks)

	consumerGroupOffsets, err := ConsumerGroupOffsets(ctx, saramaClient, offsetManager, topic)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "get consumer group offsets failed")
	}
	glog.V(2).Infof("consumer group offsets of topic %s: %+v", topic, consumerGroupOffsets)

	readConsumerGroupOffsets, err := GetRealOffset(ctx, saramaClient, topic, consumerGroupOffsets)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "get consumer group offsets failed")
	}
	glog.V(2).Infof("real consumer group offsets of topic %s: %+v", topic, readConsumerGroupOffsets)

	return combineConsumerGroupAndHighwaterMark(
		readConsumerGroupOffsets,
		currentHighWaterMarks,
	), nil
}

// highWaterMarksWithRetry calls HighWaterMarks and retries with bounded backoff while the error
// is transient (for example a partition leader election during startup). Non-transient errors are
// returned immediately, and the total wait stays bounded so a genuinely broken broker still fails
// startup.
func highWaterMarksWithRetry(
	ctx context.Context,
	saramaClient sarama.Client,
	topic Topic,
	waiter libtime.WaiterDuration,
) (PartitionOffsets, error) {
	delay := highWaterMarksRetryBaseDelay
	var lastErr error
	for attempt := 1; attempt <= highWaterMarksMaxAttempts; attempt++ {
		select {
		case <-ctx.Done():
			return nil, errors.Wrapf(ctx, ctx.Err(), "highwater marks retry cancelled")
		default:
		}

		currentHighWaterMarks, err := HighWaterMarks(ctx, saramaClient, topic)
		if err == nil {
			return currentHighWaterMarks, nil
		}
		lastErr = err
		if !IsTransientBrokerError(err) {
			return nil, err
		}
		if attempt == highWaterMarksMaxAttempts {
			break
		}
		glog.V(2).Infof(
			"highwater marks attempt %d/%d failed transiently, retrying in %v: %v",
			attempt,
			highWaterMarksMaxAttempts,
			delay,
			err,
		)
		if err := waiter.Wait(ctx, delay); err != nil {
			return nil, errors.Wrapf(ctx, err, "wait before highwater marks retry failed")
		}
		delay *= 2
		if delay > highWaterMarksRetryMaxDelay {
			delay = highWaterMarksRetryMaxDelay
		}
	}
	return nil, lastErr
}

// combineConsumerGroupAndHighwaterMark combines consumer group offsets with highwater marks to determine trigger offsets.
func combineConsumerGroupAndHighwaterMark(
	consumerGroupOffsets map[Partition]Offset,
	currentHighWaterMarks map[Partition]Offset,
) map[Partition]Offset {

	triggerOffsets := map[Partition]Offset{}

	for partition, highwaterMarkOffset := range currentHighWaterMarks {
		if highwaterMarkOffset == 0 {
			glog.V(3).Infof("highwater mark offset = 0 => skip")
			continue
		}
		consumerGroupOffset := consumerGroupOffsets[partition]
		if consumerGroupOffset == Offset(sarama.OffsetNewest) {
			glog.V(3).Infof("consumer group offset = newest => skip")
			continue
		}

		if consumerGroupOffset == highwaterMarkOffset {
			glog.V(3).
				Infof("currentOffset(%d) == highwaterMarkOffset(%d) => skip", consumerGroupOffset, highwaterMarkOffset)
			continue
		}

		// highwater mark offset is last seen offset + 1, so we have to sub one
		triggerOffsets[partition] = highwaterMarkOffset - 1
	}

	return triggerOffsets
}
