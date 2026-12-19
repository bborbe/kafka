// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestCombineConsumerGroupAndHighwaterMark(t *testing.T) {
	tests := []struct {
		offsets    map[Partition]Offset
		highwaters map[Partition]Offset
		want       map[Partition]Offset
		name       string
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
