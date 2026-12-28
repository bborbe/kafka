// Copyright (c) 2023 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"context"
	"time"

	"github.com/IBM/sarama"
	"github.com/bborbe/errors"
	"github.com/bborbe/log"
	"github.com/bborbe/run"
	"github.com/golang/glog"
)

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

		triggerOffsets, err := createTriggerOffsets(
			ctx,
			saramaClient,
			topic,
			offsetManager,
			triggerOffsetsBackoff,
		)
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

// triggerOffsetsBackoff bounds retries of the startup trigger-offset computation.
// Transient broker errors (for example ErrNotLeaderForPartition during a broker
// restart) are retried; every other error fails on the first attempt.
var triggerOffsetsBackoff = run.Backoff{
	Delay:       time.Second,
	Factor:      2,
	Retries:     5,
	IsRetryAble: IsTransientBrokerError,
}

// createTriggerOffsets creates a map of offsets to trigger processing based on highwater marks.
func createTriggerOffsets(
	ctx context.Context,
	saramaClient sarama.Client,
	topic Topic,
	offsetManager OffsetManager,
	backoff run.Backoff,
) (map[Partition]Offset, error) {
	var triggerOffsets map[Partition]Offset
	err := run.Retry(backoff, func(ctx context.Context) error {
		currentHighWaterMarks, err := HighWaterMarks(ctx, saramaClient, topic)
		if err != nil {
			return errors.Wrapf(ctx, err, "get highwater marks failed")
		}
		glog.V(2).
			Infof("current highwater mark offsets of topic %s: %+v", topic, currentHighWaterMarks)

		consumerGroupOffsets, err := ConsumerGroupOffsets(ctx, saramaClient, offsetManager, topic)
		if err != nil {
			return errors.Wrapf(ctx, err, "get consumer group offsets failed")
		}
		glog.V(2).Infof("consumer group offsets of topic %s: %+v", topic, consumerGroupOffsets)

		readConsumerGroupOffsets, err := GetRealOffset(
			ctx,
			saramaClient,
			topic,
			consumerGroupOffsets,
		)
		if err != nil {
			return errors.Wrapf(ctx, err, "get consumer group offsets failed")
		}
		glog.V(2).
			Infof("real consumer group offsets of topic %s: %+v", topic, readConsumerGroupOffsets)

		triggerOffsets = combineConsumerGroupAndHighwaterMark(
			readConsumerGroupOffsets,
			currentHighWaterMarks,
		)
		return nil
	})(ctx)
	if err != nil {
		return nil, err
	}
	return triggerOffsets, nil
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

		// A stored offset at or beyond the highwater mark means the consumer is caught up
		// (a stored offset above the highwater falls back to newest, which is the highwater
		// itself). Skip it so the trigger fires at startup instead of waiting for a message
		// that may never arrive on an idle topic.
		if consumerGroupOffset >= highwaterMarkOffset {
			glog.V(3).
				Infof("currentOffset(%d) >= highwaterMarkOffset(%d) => skip", consumerGroupOffset, highwaterMarkOffset)
			continue
		}

		// highwater mark offset is last seen offset + 1, so we have to sub one
		triggerOffsets[partition] = highwaterMarkOffset - 1
	}

	return triggerOffsets
}
