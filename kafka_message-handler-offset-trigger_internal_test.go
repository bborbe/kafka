// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/bborbe/run"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func waitForTrigger(t *testing.T, trigger run.Trigger) {
	t.Helper()
	select {
	case <-trigger.Done():
	case <-time.After(time.Second):
		t.Fatalf("trigger did not fire within timeout")
	}
}

func TestOffsetTriggerPendingGauge(t *testing.T) {
	topic := Topic("test-offset-trigger-pending-gauge")
	trigger := run.NewTrigger()
	handler := NewOffsetTriggerMessageHandler(
		PartitionOffsets{0: 5},
		topic,
		trigger,
	)

	if value := testutil.ToFloat64(consumerOffsetTriggerPending.With(prometheus.Labels{
		"topic": topic.String(),
	})); value != 1 {
		t.Fatalf("expected pending gauge to be 1 before trigger fires, got %v", value)
	}

	if err := handler.ConsumeMessage(context.Background(), &sarama.ConsumerMessage{
		Partition: 0,
		Offset:    5,
	}); err != nil {
		t.Fatalf("consume message failed: %v", err)
	}
	waitForTrigger(t, trigger)

	if value := testutil.ToFloat64(consumerOffsetTriggerPending.With(prometheus.Labels{
		"topic": topic.String(),
	})); value != 0 {
		t.Fatalf("expected pending gauge to be 0 after trigger fires, got %v", value)
	}
}

func TestOffsetTriggerPendingMetricContract(t *testing.T) {
	topic := Topic("test-offset-trigger-pending-contract")
	NewOffsetTriggerMessageHandler(
		PartitionOffsets{0: 5},
		topic,
		run.NewTrigger(),
	)

	value, ok := offsetTriggerPendingSeries(t, topic)
	if !ok {
		t.Fatalf("expected metric family kafka_consumer_offset_trigger_pending")
	}
	if value != 1 {
		t.Errorf("expected series for topic %q to have value 1, got %v", topic, value)
	}
}

func offsetTriggerPendingSeries(t *testing.T, topic Topic) (float64, bool) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics failed: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "kafka_consumer_offset_trigger_pending" {
			continue
		}
		var value float64
		found := false
		for _, metric := range family.GetMetric() {
			labels := metric.GetLabel()
			if len(labels) != 1 || labels[0].GetName() != "topic" {
				t.Errorf("expected series labels [topic], got %d labels", len(labels))
				continue
			}
			if labels[0].GetValue() == topic.String() {
				found = true
				value = metric.GetGauge().GetValue()
			}
		}
		if !found {
			t.Fatalf("expected series with topic label %q", topic)
		}
		return value, true
	}
	return 0, false
}

func TestOffsetTriggerPendingCountsMultipleHandlers(t *testing.T) {
	topic := Topic("test-offset-trigger-pending-multiple")
	firstTrigger := run.NewTrigger()
	firstHandler := NewOffsetTriggerMessageHandler(
		PartitionOffsets{0: 5},
		topic,
		firstTrigger,
	)
	secondTrigger := run.NewTrigger()
	secondHandler := NewOffsetTriggerMessageHandler(
		PartitionOffsets{0: 5},
		topic,
		secondTrigger,
	)

	pending := func() float64 {
		return testutil.ToFloat64(consumerOffsetTriggerPending.With(prometheus.Labels{
			"topic": topic.String(),
		}))
	}

	if value := pending(); value != 2 {
		t.Fatalf("expected pending gauge to be 2 after two handlers, got %v", value)
	}

	if err := firstHandler.ConsumeMessage(context.Background(), &sarama.ConsumerMessage{
		Partition: 0,
		Offset:    5,
	}); err != nil {
		t.Fatalf("consume message failed: %v", err)
	}
	waitForTrigger(t, firstTrigger)
	if value := pending(); value != 1 {
		t.Fatalf("expected pending gauge to be 1 after first trigger fires, got %v", value)
	}

	if err := secondHandler.ConsumeMessage(context.Background(), &sarama.ConsumerMessage{
		Partition: 0,
		Offset:    5,
	}); err != nil {
		t.Fatalf("consume message failed: %v", err)
	}
	waitForTrigger(t, secondTrigger)
	if value := pending(); value != 0 {
		t.Fatalf("expected pending gauge to be 0 after second trigger fires, got %v", value)
	}
}
