// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/matryer/is"
	"gopkg.in/tomb.v2"
)

// fakeEvents is a Kinesis event stream the test feeds by hand. It never ends
// on its own, so the listener never needs a Kinesis client.
type fakeEvents struct {
	ch chan types.SubscribeToShardEventStream
}

func (f *fakeEvents) Events() <-chan types.SubscribeToShardEventStream { return f.ch }
func (f *fakeEvents) Close() error                                     { return nil }
func (f *fakeEvents) Err() error                                       { return nil }

func eventOf(seqs ...string) types.SubscribeToShardEventStream {
	ev := &types.SubscribeToShardEventStreamMemberSubscribeToShardEvent{}
	for _, s := range seqs {
		ev.Value.Records = append(ev.Value.Records, types.Record{
			SequenceNumber: aws.String(s),
			PartitionKey:   aws.String("k"),
			Data:           []byte("d-" + s),
		})
	}
	return ev
}

// startListener runs listenShard for shard on a fake stream, on a source that
// resumed from state. Read is the only consumer of the buffer, as in the
// connector.
func startListener(t *testing.T, state position) (*Source, *fakeEvents) {
	t.Helper()
	s := newSource()
	s.state = resumeState{pos: state}
	s.trk = newTracker(state)
	s.tomb = &tomb.Tomb{}
	ctx, cancel := context.WithCancel(context.Background())
	feed := &fakeEvents{ch: make(chan types.SubscribeToShardEventStream, 10)}
	stream := kinesis.NewSubscribeToShardEventStream(func(es *kinesis.SubscribeToShardEventStream) {
		es.Reader = feed
	})
	s.tomb.Go(func() error {
		return s.listenShard(ctx, "s-0", stream, types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon})
	})
	t.Cleanup(func() {
		s.tomb.Kill(nil)
		cancel()
		_ = s.tomb.Wait()
	})
	return s, feed
}

func readWithin(t *testing.T, s *Source) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec, err := s.Read(ctx)
	if err != nil {
		return "", err
	}
	return string(rec.Payload.After.Bytes()), nil
}

// AFTER_SEQUENCE_NUMBER may send the record at the resume point again
// (localstack does). The listener must drop it: the saved position already
// covers it, and Read refuses a shard that does not move forward.
func TestListenShard_DropsRecordAtSavedSequenceNumber(t *testing.T) {
	is := is.New(t)
	saved := newPosition()
	saved.Shards["s-0"] = shardPosition{SequenceNumber: "100"}
	s, feed := startListener(t, saved)

	feed.ch <- eventOf("100", "101")
	got, err := readWithin(t, s)
	is.NoErr(err)
	is.Equal(got, "d-101")
}

// Records of a shard the saved position does not know are all new.
func TestListenShard_NoSavedSequenceNumberKeepsEverything(t *testing.T) {
	is := is.New(t)
	s, feed := startListener(t, newPosition())

	feed.ch <- eventOf("100", "101")
	got, err := readWithin(t, s)
	is.NoErr(err)
	is.Equal(got, "d-100")
}

// A listener that fails must fail Read, not leave the pipeline waiting.
func TestRead_SurfacesListenerError(t *testing.T) {
	is := is.New(t)
	s, feed := startListener(t, newPosition())

	// An event type the listener does not know.
	feed.ch <- &types.UnknownUnionMember{Tag: "bogus"}
	_, err := readWithin(t, s)
	is.True(err != nil)
	is.True(strings.Contains(err.Error(), "shard listener failed"))
	is.True(!errors.Is(err, context.DeadlineExceeded))
}
