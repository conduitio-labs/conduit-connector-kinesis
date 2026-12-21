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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	testutils "github.com/conduitio-labs/conduit-connector-kinesis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// These tests need the localstack from test/docker-compose.yml (see
// KINESIS_TEST_URL in test/utils.go).

// read is a record as the engine sees it.
type read struct {
	payload string
	shard   string
	pos     opencdc.Position
}

// readN reads n records, failing the test if they do not arrive in time.
func readN(ctx context.Context, t *testing.T, src *Source, n int) []read {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	var out []read
	for len(out) < n {
		rec, err := src.Read(ctx)
		if err != nil {
			t.Fatalf("read %d of %d records: %v", len(out), n, err)
		}
		out = append(out, read{
			payload: string(rec.Payload.After.Bytes()),
			shard:   strings.TrimPrefix(rec.Metadata["shardId"], "kinesis-"),
			pos:     rec.Position,
		})
	}
	return out
}

// readQuiet reads until nothing arrives for quiet.
func readQuiet(ctx context.Context, t *testing.T, src *Source, quiet time.Duration) []read {
	t.Helper()
	var out []read
	for {
		rctx, cancel := context.WithTimeout(ctx, quiet)
		rec, err := src.Read(rctx)
		timedOut := rctx.Err() != nil
		cancel()
		if err != nil {
			if !timedOut {
				t.Fatalf("read: %v", err)
			}
			return out
		}
		out = append(out, read{
			payload: string(rec.Payload.After.Bytes()),
			shard:   strings.TrimPrefix(rec.Metadata["shardId"], "kinesis-"),
			pos:     rec.Position,
		})
	}
}

func payloads(rs []read) []string {
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.payload
	}
	return out
}

// byShard groups payloads per shard, in read order.
func byShard(rs []read) map[string][]string {
	out := map[string][]string{}
	for _, r := range rs {
		out[r.shard] = append(out[r.shard], r.payload)
	}
	return out
}

// A restart from the position of any record neither skips nor repeats records
// of any shard: per shard, the records after the restart are exactly the ones
// that followed the acked record. With a single sequence number for the stream
// (before 0.3.0) the other shards were resumed from a foreign sequence number.
func TestSource_MultiShardResumeNeitherSkipsNorRepeats(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	const shards, perShard = 3, 8
	streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, shards)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	// Write the shards one after the other, so that the sequence numbers of
	// the shards are far apart: a foreign sequence number skips or repeats a
	// whole shard.
	keys := testutils.OpenShardHashKeys(ctx, is, client, streamName)
	is.Equal(len(keys), shards)
	var ids []string
	for id := range keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		for i := 0; i < perShard; i++ {
			testutils.PutRecordToHashKey(ctx, is, client, streamName, keys[id], fmt.Sprintf("%s/%02d", id, i))
		}
	}

	first := newTestSource(streamName)
	defer teardownQuietly(ctx, first)
	is.NoErr(first.Open(ctx, nil))
	all := readN(ctx, t, first, shards*perShard)
	is.NoErr(first.Teardown(ctx))

	// the order within a shard is the order it was written in
	for id, got := range byShard(all) {
		for i, p := range got {
			is.Equal(p, fmt.Sprintf("%s/%02d", id, i))
		}
	}

	// Records written by an earlier cut stay in the stream and are read by
	// the later ones.
	extra := map[string][]string{}

	// ack cut points: after the first record, in the middle, and before the last
	for _, cut := range []int{0, len(all) / 2, len(all) - 2} {
		t.Run(fmt.Sprintf("acked up to record %d", cut), func(t *testing.T) {
			is := is.New(t)
			want := byShard(all[cut+1:])

			src := newTestSource(streamName)
			defer teardownQuietly(ctx, src)
			is.NoErr(src.Open(ctx, all[cut].pos))
			got := readQuiet(ctx, t, src, 5*time.Second)

			// Keep writing: the resumed source also reads new records of all shards.
			for _, id := range ids {
				p := fmt.Sprintf("%s/new-%d", id, cut)
				testutils.PutRecordToHashKey(ctx, is, client, streamName, keys[id], p)
			}
			got = append(got, readN(ctx, t, src, len(ids))...)
			is.NoErr(src.Teardown(ctx))

			gotByShard := byShard(got)
			for _, id := range ids {
				wantShard := append(append([]string{}, want[id]...), extra[id]...)
				wantShard = append(wantShard, fmt.Sprintf("%s/new-%d", id, cut))
				is.Equal(gotByShard[id], wantShard) // no skip, no repeat, nothing misattributed
				extra[id] = append(extra[id], fmt.Sprintf("%s/new-%d", id, cut))
			}
		})
	}
}

// A position that came out of connector v0.2.2 cannot say where the other
// shards are. It is migrated on a one shard stream and refused otherwise.
func TestSource_LegacyPosition(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx := context.Background()

	// legacyOf writes a position in the v0.2.2 format, byte for byte like the
	// fixture that was captured from v0.2.2.
	fixture := v022Position(t)
	legacyOf := func(shardID, seq string) opencdc.Position {
		b, err := json.Marshal(legacyPosition{SequenceNumber: seq, ShardID: shardID})
		if err != nil {
			t.Fatal(err)
		}
		return opencdc.Position(b)
	}
	var fx legacyPosition
	if err := json.Unmarshal(fixture, &fx); err != nil {
		t.Fatal(err)
	}
	if got := legacyOf(fx.ShardID, fx.SequenceNumber); !bytes.Equal(got, fixture) {
		t.Fatalf("test helper does not write the v0.2.2 format:\n  %s\n  %s", got, fixture)
	}

	t.Run("one shard: migrated", func(t *testing.T) {
		is := is.New(t)
		streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 1)
		defer cleanup()
		client := testutils.NewTestClient(ctx, is)
		testutils.PutRecords(ctx, is, client, streamName, 0, 6)

		// the sequence number of record 2, as v0.2.2 would have saved it
		probe := newTestSource(streamName)
		defer teardownQuietly(ctx, probe)
		is.NoErr(probe.Open(ctx, nil))
		recs := readN(ctx, t, probe, 6)
		is.NoErr(probe.Teardown(ctx))
		d2, err := decodePosition(recs[2].pos)
		is.NoErr(err)
		seq := d2.pos.Shards[recs[2].shard].SequenceNumber

		src := newTestSource(streamName)
		defer teardownQuietly(ctx, src)
		is.NoErr(src.Open(ctx, legacyOf(recs[2].shard, seq)))
		got := readN(ctx, t, src, 3)
		is.NoErr(src.Teardown(ctx))
		is.Equal(payloads(got), []string{"rec-0003", "rec-0004", "rec-0005"})

		// positions are in the new format from the first record on
		d, err := decodePosition(got[0].pos)
		is.NoErr(err)
		is.True(d.legacy == nil)
		is.Equal(d.pos.Version, positionVersion)
	})

	t.Run("several shards: refused before anything is created", func(t *testing.T) {
		is := is.New(t)
		streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 2)
		defer cleanup()
		client := testutils.NewTestClient(ctx, is)

		src := newTestSource(streamName)
		defer teardownQuietly(ctx, src)
		err := src.Open(ctx, fixture)
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.Code, CodeLegacyPositionAmbiguous)
		is.Equal(pe.ConfigPath, "streamName")
		is.True(strings.Contains(err.Error(), "startFromLatest"))
		// nothing was registered in AWS
		is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
		is.NoErr(src.Teardown(ctx))
	})
}

// A position the stream cannot honor stops the pipeline with a coded error.
func TestSource_PositionFailsClosed(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx := context.Background()

	t.Run("shard that is not in the stream", func(t *testing.T) {
		is := is.New(t)
		streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 2)
		defer cleanup()
		client := testutils.NewTestClient(ctx, is)

		src := newTestSource(streamName)
		defer teardownQuietly(ctx, src)
		err := src.Open(ctx, opencdc.Position(`{"version":1,"shards":{"shardId-000000000099":{"sequenceNumber":"123"}}}`))
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.Code, CodeShardMissing)
		is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
		is.NoErr(src.Teardown(ctx))
	})

	t.Run("unknown version", func(t *testing.T) {
		is := is.New(t)
		streamName, cleanup := testutils.SetupTestStream(ctx, is)
		defer cleanup()

		src := newTestSource(streamName)
		defer teardownQuietly(ctx, src)
		err := src.Open(ctx, opencdc.Position(`{"version":7,"shards":{}}`))
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.Code, CodePositionVersionUnsupported)
		is.NoErr(src.Teardown(ctx))
	})

	t.Run("sequence number that Kinesis refuses", func(t *testing.T) {
		is := is.New(t)
		streamName, cleanup := testutils.SetupTestStream(ctx, is)
		defer cleanup()
		client := testutils.NewTestClient(ctx, is)

		src := newTestSource(streamName)
		defer teardownQuietly(ctx, src)
		base := src.httpClient.Transport
		// Answer SubscribeToShard like Kinesis does for a sequence number
		// that is out of the retention period.
		src.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.Contains(r.Header.Get("X-Amz-Target"), "SubscribeToShard") {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Header:     http.Header{"Content-Type": []string{"application/x-amz-json-1.1"}},
					Body: io.NopCloser(strings.NewReader(
						`{"__type":"InvalidArgumentException","message":"StartingSequenceNumber is beyond the retention"}`)),
					Request: r,
				}, nil
			}
			return base.RoundTrip(r)
		})}

		err := src.Open(ctx, opencdc.Position(`{"version":1,"shards":{"shardId-000000000000":{"sequenceNumber":"4968"}}}`))
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.Code, CodePositionExpired)
		is.NoErr(src.Teardown(ctx))
		is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
	})
}

// splitShard splits the shard in two halves.
func splitShard(ctx context.Context, is *is.I, client *kinesis.Client, streamName, shardID string) {
	out, err := client.ListShards(ctx, &kinesis.ListShardsInput{StreamName: &streamName})
	is.NoErr(err)
	var hk *types.HashKeyRange
	for _, sh := range out.Shards {
		if *sh.ShardId == shardID {
			hk = sh.HashKeyRange
		}
	}
	is.True(hk != nil)
	start, _ := new(big.Int).SetString(*hk.StartingHashKey, 10)
	end, _ := new(big.Int).SetString(*hk.EndingHashKey, 10)
	mid := new(big.Int).Rsh(new(big.Int).Add(start, end), 1)
	_, err = client.SplitShard(ctx, &kinesis.SplitShardInput{
		StreamName:         &streamName,
		ShardToSplit:       &shardID,
		NewStartingHashKey: aws.String(mid.String()),
	})
	is.NoErr(err)
	testutils.WaitStreamActive(ctx, is, client, streamName)
}

// After a split, the records of the closed parent are read before any record of
// its children, and the position says so, so a restart cannot read a child
// before the parent is drained.
func TestSource_SplitReadsParentBeforeChildren(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 1)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	testutils.PutRecords(ctx, is, client, streamName, 0, 4) // parent: rec-0000..0003
	splitShard(ctx, is, client, streamName, "shardId-000000000000")
	keys := testutils.OpenShardHashKeys(ctx, is, client, streamName)
	is.Equal(len(keys), 2)
	for id, hk := range keys {
		for i := 0; i < 3; i++ {
			testutils.PutRecordToHashKey(ctx, is, client, streamName, hk, fmt.Sprintf("%s/%d", id, i))
		}
	}

	first := newTestSource(streamName)
	defer teardownQuietly(ctx, first)
	is.NoErr(first.Open(ctx, nil))
	all := readN(ctx, t, first, 4+6)
	is.NoErr(first.Teardown(ctx))

	// the parent's records come first
	is.Equal(payloads(all[:4]), []string{"rec-0000", "rec-0001", "rec-0002", "rec-0003"})
	for _, r := range all[4:] {
		is.True(r.shard != "shardId-000000000000")
		// the child's records carry the parent as drained
		d, err := decodePosition(r.pos)
		is.NoErr(err)
		is.True(d.pos.Shards["shardId-000000000000"].Done)
	}

	// restart from a child record: the parent is not read again, the
	// children continue after their last record
	src := newTestSource(streamName)
	defer teardownQuietly(ctx, src)
	is.NoErr(src.Open(ctx, all[6].pos))
	got := readQuiet(ctx, t, src, 5*time.Second)
	is.NoErr(src.Teardown(ctx))
	want := byShard(all[7:])
	is.Equal(len(byShard(got)), len(want))
	for shard, w := range want {
		is.Equal(byShard(got)[shard], w)
	}
	for _, r := range got {
		is.True(r.shard != "shardId-000000000000")
	}
}

// A split while the pipeline runs: the children are picked up when the parent
// is drained, without a restart.
func TestSource_SplitWhileRunning(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 1)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	testutils.PutRecords(ctx, is, client, streamName, 0, 3)
	src := newTestSource(streamName)
	defer teardownQuietly(ctx, src)
	is.NoErr(src.Open(ctx, nil))
	before := readN(ctx, t, src, 3)
	is.Equal(payloads(before), []string{"rec-0000", "rec-0001", "rec-0002"})

	splitShard(ctx, is, client, streamName, "shardId-000000000000")
	keys := testutils.OpenShardHashKeys(ctx, is, client, streamName)
	for id, hk := range keys {
		testutils.PutRecordToHashKey(ctx, is, client, streamName, hk, id+"/after-split")
	}

	after := readN(ctx, t, src, len(keys))
	is.NoErr(src.Teardown(ctx))
	got := map[string]bool{}
	for _, r := range after {
		got[r.payload] = true
		d, err := decodePosition(r.pos)
		is.NoErr(err)
		is.True(d.pos.Shards["shardId-000000000000"].Done)
	}
	for id := range keys {
		is.True(got[id+"/after-split"])
	}
}
