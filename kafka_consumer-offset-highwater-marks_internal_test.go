// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"context"
	stderrors "errors"
	"testing"

	"github.com/IBM/sarama"
)

func TestCombineConsumerGroupAndHighwaterMark(t *testing.T) {
	tests := []struct {
		name       string
		offsets    map[Partition]Offset
		highwaters map[Partition]Offset
		want       map[Partition]Offset
	}{
		{
			name:       "offset behind highwater needs a trigger at highwater-1",
			offsets:    map[Partition]Offset{0: 100},
			highwaters: map[Partition]Offset{0: 200},
			want:       map[Partition]Offset{0: 199},
		},
		{
			name:       "offset equal to highwater is caught up and skipped",
			offsets:    map[Partition]Offset{0: 200},
			highwaters: map[Partition]Offset{0: 200},
			want:       map[Partition]Offset{},
		},
		{
			name:       "offset ahead of highwater (out of range, falls back to newest) is caught up and skipped",
			offsets:    map[Partition]Offset{0: 250},
			highwaters: map[Partition]Offset{0: 200},
			want:       map[Partition]Offset{},
		},
		{
			name:       "offset newest is skipped",
			offsets:    map[Partition]Offset{0: Offset(sarama.OffsetNewest)},
			highwaters: map[Partition]Offset{0: 200},
			want:       map[Partition]Offset{},
		},
		{
			name:       "empty topic highwater 0 is skipped",
			offsets:    map[Partition]Offset{0: 0},
			highwaters: map[Partition]Offset{0: 0},
			want:       map[Partition]Offset{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := combineConsumerGroupAndHighwaterMark(tt.offsets, tt.highwaters)
			if len(got) != len(tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
			for partition, wantOffset := range tt.want {
				if got[partition] != wantOffset {
					t.Fatalf("partition %d: got %d, want %d", partition, got[partition], wantOffset)
				}
			}
		})
	}
}

func TestCreateTriggerOffsets_RetriesEachTransientErrorClass(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "not leader for partition", err: sarama.ErrNotLeaderForPartition},
		{name: "unknown topic or partition", err: sarama.ErrUnknownTopicOrPartition},
		{name: "not coordinator for consumer", err: sarama.ErrNotCoordinatorForConsumer},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backoff := triggerOffsetsBackoff
			backoff.Delay = 0
			client := &testSaramaClient{
				partitions:      []int32{0},
				getOffset:       10,
				getOffsetErrors: []error{tt.err},
			}
			offsetManager := &fakeOffsetManager{nextOffset: Offset(5)}

			got, err := createTriggerOffsets(
				context.Background(),
				client,
				Topic("test-topic"),
				offsetManager,
				backoff,
			)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if client.getOffsetCalls != 2 {
				t.Errorf("expected 2 GetOffset calls, got %d", client.getOffsetCalls)
			}
			want := map[Partition]Offset{0: 9}
			if len(got) != len(want) || got[0] != want[0] {
				t.Errorf("got %v, want %v", got, want)
			}
		})
	}
}

func TestCreateTriggerOffsets_ExhaustsRetriesOnPersistentTransientError(t *testing.T) {
	backoff := triggerOffsetsBackoff
	backoff.Delay = 0
	backoff.Retries = 2
	client := &testSaramaClient{
		partitions:   []int32{0},
		getOffsetErr: sarama.ErrNotLeaderForPartition,
	}
	offsetManager := &fakeOffsetManager{nextOffset: Offset(5)}

	_, err := createTriggerOffsets(
		context.Background(),
		client,
		Topic("test-topic"),
		offsetManager,
		backoff,
	)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if client.getOffsetCalls != 3 {
		t.Errorf("expected 3 GetOffset calls, got %d", client.getOffsetCalls)
	}
	if !IsTransientBrokerError(err) {
		t.Errorf("expected exhausted error to remain transient, got: %v", err)
	}
}

func TestCreateTriggerOffsets_DoesNotRetryNonTransientError(t *testing.T) {
	backoff := triggerOffsetsBackoff
	backoff.Delay = 0
	client := &testSaramaClient{
		partitions:   []int32{0},
		getOffsetErr: stderrors.New("boom"),
	}
	offsetManager := &fakeOffsetManager{nextOffset: Offset(5)}

	_, err := createTriggerOffsets(
		context.Background(),
		client,
		Topic("test-topic"),
		offsetManager,
		backoff,
	)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if client.getOffsetCalls != 1 {
		t.Errorf("expected 1 GetOffset call, got %d", client.getOffsetCalls)
	}
}

func TestCreateTriggerOffsets_SucceedsFirstAttempt(t *testing.T) {
	backoff := triggerOffsetsBackoff
	backoff.Delay = 0
	client := &testSaramaClient{
		partitions: []int32{0},
		getOffset:  10,
	}
	offsetManager := &fakeOffsetManager{nextOffset: Offset(5)}

	got, err := createTriggerOffsets(
		context.Background(),
		client,
		Topic("test-topic"),
		offsetManager,
		backoff,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client.getOffsetCalls != 1 {
		t.Errorf("expected 1 GetOffset call, got %d", client.getOffsetCalls)
	}
	want := map[Partition]Offset{0: 9}
	if len(got) != len(want) || got[0] != want[0] {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestCreateTriggerOffsets_RetriesOffsetManagerCoordinatorError(t *testing.T) {
	backoff := triggerOffsetsBackoff
	backoff.Delay = 0
	backoff.Retries = 1
	client := &testSaramaClient{
		partitions: []int32{0},
		getOffset:  10,
	}
	offsetManager := &fakeOffsetManager{
		nextOffset:    Offset(5),
		nextOffsetErr: sarama.ErrNotCoordinatorForConsumer,
	}

	_, err := createTriggerOffsets(
		context.Background(),
		client,
		Topic("test-topic"),
		offsetManager,
		backoff,
	)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if client.getOffsetCalls != 2 {
		t.Errorf("expected 2 GetOffset calls, got %d", client.getOffsetCalls)
	}
}
