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
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// v022Position is a position written by connector v0.2.2 (captured from a
// real run against localstack): the record's own shard and sequence number.
func v022Position(t *testing.T) opencdc.Position {
	t.Helper()
	b, err := os.ReadFile("testdata/v0.2.2-position.json")
	if err != nil {
		t.Fatal(err)
	}
	return opencdc.Position(strings.TrimSpace(string(b)))
}

func shardsOf(ids ...string) []types.Shard {
	var out []types.Shard
	for _, id := range ids {
		out = append(out, types.Shard{ShardId: aws.String(id)})
	}
	return out
}

func errCode(err error) string {
	var pe *PositionError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

func TestDecodePosition(t *testing.T) {
	legacy := v022Position(t)

	tests := []struct {
		name       string
		in         string
		wantCode   string
		wantLegacy bool
		wantShards int
	}{
		{name: "v0.2.2 position", in: string(legacy), wantLegacy: true},
		{name: "version 1", in: `{"version":1,"shards":{"s-0":{"sequenceNumber":"123"},"s-1":{"done":true}}}`, wantShards: 2},
		{name: "version 1 with startedAt", in: `{"version":1,"startedAt":"2026-12-01T10:00:00Z","shards":{}}`},
		{name: "version 1 with serverStartedAt", in: `{"version":1,"serverStartedAt":"2026-12-01T10:00:00Z","shards":{}}`},
		{name: "unknown version", in: `{"version":2,"shards":{}}`, wantCode: CodePositionVersionUnsupported},
		{name: "version 0", in: `{"version":0,"shards":{}}`, wantCode: CodePositionVersionUnsupported},
		{name: "not json", in: `kinesis`, wantCode: CodePositionInvalid},
		{name: "empty object", in: `{}`, wantCode: CodePositionInvalid},
		{name: "legacy without shard", in: `{"sequenceNumber":"1"}`, wantCode: CodePositionInvalid},
		{name: "shard without progress", in: `{"version":1,"shards":{"s-0":{}}}`, wantCode: CodePositionInvalid},
		{name: "non numeric sequence", in: `{"version":1,"shards":{"s-0":{"sequenceNumber":"abc"}}}`, wantCode: CodePositionInvalid},
		{name: "negative sequence", in: `{"version":1,"shards":{"s-0":{"sequenceNumber":"-4"}}}`, wantCode: CodePositionInvalid},
		{name: "empty shard id", in: `{"version":1,"shards":{"":{"sequenceNumber":"4"}}}`, wantCode: CodePositionInvalid},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			d, err := decodePosition(opencdc.Position(tc.in))
			if tc.wantCode != "" {
				is.Equal(errCode(err), tc.wantCode)
				return
			}
			is.NoErr(err)
			is.Equal(d.legacy != nil, tc.wantLegacy)
			is.Equal(len(d.pos.Shards), tc.wantShards)
		})
	}
}

func TestResolvePosition(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	legacy := v022Position(t)

	t.Run("no position", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0", "s-1"), nil, false, true, now, &now)
		is.NoErr(err)
		is.True(st.fresh)
		is.True(st.pos.ServerStartedAt == nil)
	})
	t.Run("no position, from latest records when it started", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0"), nil, true, true, now, &now)
		is.NoErr(err)
		is.Equal(*st.pos.ServerStartedAt, now)
	})
	t.Run("no position, from latest, host clock ahead of AWS: anchored on AWS's clock", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0"), nil, true, true, now.Add(time.Hour), &now)
		is.NoErr(err)
		is.Equal(*st.pos.ServerStartedAt, now)
	})
	t.Run("no position, from latest, no AWS time: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), nil, true, true, now, nil)
		is.Equal(errCode(err), CodeServerTimeUnavailable)
	})
	t.Run("0.3.0 host-clock startedAt is not trusted", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0", "s-1"),
			opencdc.Position(`{"version":1,"startedAt":"2026-12-01T10:00:00Z","shards":{"s-0":{"sequenceNumber":"5"}}}`), true, false, now, &now)
		is.NoErr(err)
		is.True(st.pos.ServerStartedAt == nil)
		is.Equal(startFor("s-1", st, true, true).Type, types.ShardIteratorTypeTrimHorizon)
	})
	t.Run("no position, from latest, connector has run before: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), nil, true, false, now, &now)
		is.Equal(errCode(err), CodeStartPositionLost)
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.ConfigPath, "startFromLatest")
		is.True(strings.Contains(pe.Fix, "startFromLatest to false"))
	})
	t.Run("empty position counts as no position", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), opencdc.Position{}, true, false, now, &now)
		is.Equal(errCode(err), CodeStartPositionLost)
	})
	t.Run("no position, from the trim horizon, connector has run before: re-reads", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0"), nil, false, false, now, &now)
		is.NoErr(err)
		is.True(st.fresh)
	})
	t.Run("v0.2.2 position, one shard: migrated", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("shardId-000000000000"), legacy, false, true, now, &now)
		is.NoErr(err)
		is.Equal(st.pos.Shards["shardId-000000000000"].SequenceNumber,
			"49681356009723455645921979218468789677022021613959249922")
		is.Equal(len(st.pos.Shards), 1)
	})
	t.Run("v0.2.2 position, several shards: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("shardId-000000000000", "shardId-000000000001"), legacy, false, true, now, &now)
		is.Equal(errCode(err), CodeLegacyPositionAmbiguous)
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.ConfigPath, "streamName")
		is.True(strings.Contains(pe.Fix, "startFromLatest"))
	})
	t.Run("v0.2.2 position, stream with a closed parent: refused", func(t *testing.T) {
		is := is.New(t)
		// one open shard plus its closed parent is still two shards
		_, err := resolvePosition(shardsOf("shardId-000000000000", "shardId-000000000001"), legacy, false, true, now, &now)
		is.Equal(errCode(err), CodeLegacyPositionAmbiguous)
	})
	t.Run("v0.2.2 position, other shard: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("shardId-000000000007"), legacy, false, true, now, &now)
		is.Equal(errCode(err), CodeLegacyPositionShardMismatch)
	})
	t.Run("shard gone from the stream, not drained: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-1"),
			opencdc.Position(`{"version":1,"shards":{"s-0":{"sequenceNumber":"5"},"s-1":{"sequenceNumber":"7"}}}`), false, true, now, &now)
		is.Equal(errCode(err), CodeShardMissing)
	})
	t.Run("drained shard gone from the stream: pruned", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-1"),
			opencdc.Position(`{"version":1,"shards":{"s-0":{"sequenceNumber":"5","done":true},"s-1":{"sequenceNumber":"7"}}}`), false, true, now, &now)
		is.NoErr(err)
		_, kept := st.pos.Shards["s-0"]
		is.True(!kept)
		is.Equal(st.pos.Shards["s-1"].SequenceNumber, "7")
	})
	t.Run("unknown version: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), opencdc.Position(`{"version":9,"shards":{}}`), false, true, now, &now)
		is.Equal(errCode(err), CodePositionVersionUnsupported)
	})
}

func TestStartFor(t *testing.T) {
	startedAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	withProgress := resumeState{pos: position{Version: 1, Shards: map[string]shardPosition{"s-0": {SequenceNumber: "42"}}}}
	resumedLatest := resumeState{pos: position{Version: 1, ServerStartedAt: &startedAt, Shards: map[string]shardPosition{"s-0": {SequenceNumber: "42"}}}}

	tests := []struct {
		name    string
		shard   string
		st      resumeState
		initial bool
		latest  bool
		want    types.ShardIteratorType
		wantSeq string
	}{
		{name: "shard with progress resumes at its last record", shard: "s-0", st: withProgress, initial: true, want: types.ShardIteratorTypeAtSequenceNumber, wantSeq: "42"},
		{name: "shard with progress resumes at its last record, also from latest", shard: "s-0", st: resumedLatest, latest: true, want: types.ShardIteratorTypeAtSequenceNumber, wantSeq: "42"},
		{name: "new shard on a resume starts at the oldest record", shard: "s-1", st: withProgress, initial: true, want: types.ShardIteratorTypeTrimHorizon},
		{name: "new shard on a resume is never LATEST", shard: "s-1", st: withProgress, initial: true, latest: true, want: types.ShardIteratorTypeTrimHorizon},
		{name: "new shard when the pipeline started from latest anchors on the start time", shard: "s-1", st: resumedLatest, initial: true, latest: true, want: types.ShardIteratorTypeAtTimestamp},
		{name: "fresh start from latest", shard: "s-0", st: resumeState{fresh: true, pos: newPosition()}, initial: true, latest: true, want: types.ShardIteratorTypeLatest},
		{name: "fresh start from the oldest", shard: "s-0", st: resumeState{fresh: true, pos: newPosition()}, initial: true, want: types.ShardIteratorTypeTrimHorizon},
		{name: "child shard on a fresh start from the oldest", shard: "s-2", st: resumeState{fresh: true, pos: newPosition()}, want: types.ShardIteratorTypeTrimHorizon},
		{
			name: "child shard on a fresh start from latest is never LATEST", shard: "s-2", latest: true,
			st: resumeState{fresh: true, pos: position{Version: 1, ServerStartedAt: &startedAt, Shards: map[string]shardPosition{}}}, want: types.ShardIteratorTypeAtTimestamp,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			got := startFor(tc.shard, tc.st, tc.initial, tc.latest)
			is.Equal(got.Type, tc.want)
			if tc.wantSeq != "" {
				is.Equal(*got.SequenceNumber, tc.wantSeq)
			}
			if tc.want == types.ShardIteratorTypeAtTimestamp {
				is.True(got.Timestamp.Before(startedAt))
			}
		})
	}
}

// The anchor of a start from LATEST is the earlier of the host clock and AWS's
// clock. Connector 0.3.0 used the host clock alone: a host ahead of AWS put the
// anchor after records the first run had not read yet.
func TestStartAnchor(t *testing.T) {
	aws := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		host time.Time
		want time.Time
	}{
		{name: "host clock an hour ahead", host: aws.Add(time.Hour), want: aws},
		{name: "host clock ten seconds ahead", host: aws.Add(10 * time.Second), want: aws},
		{name: "host clock behind", host: aws.Add(-time.Minute), want: aws.Add(-time.Minute)},
		{name: "clocks agree", host: aws, want: aws},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			got, err := startAnchor(tc.host, &aws)
			is.NoErr(err)
			is.Equal(got, tc.want)
		})
	}
	t.Run("no AWS time", func(t *testing.T) {
		is := is.New(t)
		_, err := startAnchor(aws, nil)
		is.Equal(errCode(err), CodeServerTimeUnavailable)
		_, err = startAnchor(aws, &time.Time{})
		is.Equal(errCode(err), CodeServerTimeUnavailable)
	})
}

func TestVerifyResume(t *testing.T) {
	is := is.New(t)
	is.NoErr(verifyResume("s-0", "100", "100"))
	// an older record is still there, so the resume record is too
	is.NoErr(verifyResume("s-0", "100", "99"))
	is.Equal(errCode(verifyResume("s-0", "100", "250")), CodePositionExpired)
	is.Equal(errCode(verifyResume("s-0", "100", "")), CodePositionExpired)
}

func TestParentsDrained(t *testing.T) {
	is := is.New(t)
	child := types.Shard{ShardId: aws.String("c"), ParentShardId: aws.String("p1"), AdjacentParentShardId: aws.String("p2")}
	listed := map[string]bool{"p1": true, "p2": true, "c": true}

	is.True(!parentsDrained(child, listed, map[string]bool{}))
	is.True(!parentsDrained(child, listed, map[string]bool{"p1": true})) // a merge waits for both parents
	is.True(parentsDrained(child, listed, map[string]bool{"p1": true, "p2": true}))
	// a parent that aged out of the stream does not hold the child back
	is.True(parentsDrained(child, map[string]bool{"p1": true, "c": true}, map[string]bool{"p1": true}))
	is.True(parentsDrained(types.Shard{ShardId: aws.String("root")}, listed, nil))
}

func TestTracker(t *testing.T) {
	t.Run("monotonic per shard", func(t *testing.T) {
		is := is.New(t)
		tr := newTracker(newPosition())
		is.NoErr(tr.advance("s-0", "9"))
		is.NoErr(tr.advance("s-0", "10")) // numeric, not lexicographic
		is.Equal(errCode(tr.advance("s-0", "10")), CodePositionRegression)
		is.Equal(errCode(tr.advance("s-0", "9")), CodePositionRegression)
		is.NoErr(tr.advance("s-1", "3")) // another shard has its own sequence
		is.Equal(tr.pos.Shards["s-0"].SequenceNumber, "10")
	})
	t.Run("a drained shard takes no more records", func(t *testing.T) {
		is := is.New(t)
		tr := newTracker(newPosition())
		is.NoErr(tr.advance("s-0", "9"))
		tr.markDone("s-0")
		is.Equal(errCode(tr.advance("s-0", "11")), CodePositionRegression)
		is.Equal(tr.pos.Shards["s-0"], shardPosition{SequenceNumber: "9", Done: true})
	})
	t.Run("an encoded position is a copy", func(t *testing.T) {
		is := is.New(t)
		tr := newTracker(newPosition())
		is.NoErr(tr.advance("s-0", "1"))
		first := tr.encode()
		is.NoErr(tr.advance("s-0", "2"))
		d, err := decodePosition(first)
		is.NoErr(err)
		is.Equal(d.pos.Shards["s-0"].SequenceNumber, "1")
	})
}

func TestExpiredError(t *testing.T) {
	is := is.New(t)
	err := expiredError("s-0", "5", fmt.Errorf("wrapped: %w", &types.InvalidArgumentException{Message: aws.String("too old")}))
	is.Equal(errCode(err), CodePositionExpired)
	err = expiredError("s-0", "5", &types.ResourceNotFoundException{})
	is.Equal(errCode(err), CodePositionExpired)

	// anything else (throttling, network) is not a position problem
	other := errors.New("connection reset")
	is.Equal(expiredError("s-0", "5", other), other)
}

// genSequenceNumber returns increasing decimal sequence numbers of different
// lengths, so that comparing them as strings would give the wrong order.
func genSequenceNumbers(t *rapid.T, label string, n int) []string {
	cur := big.NewInt(int64(rapid.IntRange(1, 1000).Draw(t, label+"-start")))
	out := make([]string, n)
	for i := range out {
		step := rapid.OneOf(
			rapid.Int64Range(1, 9),
			rapid.Int64Range(1, 1_000_000),
		).Draw(t, label+"-step")
		cur = new(big.Int).Add(cur, new(big.Int).Mul(big.NewInt(step), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(rapid.IntRange(0, 40).Draw(t, label+"-exp"))), nil)))
		out[i] = cur.String()
	}
	return out
}

func TestPositionEncodeDecodeProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := newPosition()
		if rapid.Bool().Draw(t, "hasStartedAt") {
			at := time.Unix(rapid.Int64Range(1, 4_000_000_000).Draw(t, "unix"), 0).UTC()
			p.ServerStartedAt = &at
		}
		n := rapid.IntRange(0, 12).Draw(t, "shards")
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("shardId-%012d", rapid.IntRange(0, 999).Draw(t, "id"))
			if rapid.Bool().Draw(t, "done") {
				p.Shards[id] = shardPosition{Done: true, SequenceNumber: rapid.SampledFrom([]string{"", "77"}).Draw(t, "seq")}
			} else {
				p.Shards[id] = shardPosition{SequenceNumber: genSequenceNumbers(t, "seq", 1)[0]}
			}
		}

		enc := p.encode()
		d, err := decodePosition(enc)
		if err != nil {
			t.Fatalf("decode %s: %v", enc, err)
		}
		if d.legacy != nil {
			t.Fatalf("version 1 position read as legacy: %s", enc)
		}
		if got := d.pos.encode(); string(got) != string(enc) {
			t.Fatalf("round trip changed the position:\n  %s\n  %s", enc, got)
		}
	})
}

// recordOf is one record of the model stream.
type recordOf struct {
	shard string
	seq   string
}

// TestResumeProperty is the correctness argument for the position format.
//
// Several shards each have an increasing run of records. A reader returns them
// in some interleaving (the read order); positions are built the way Read
// builds them. The engine acks in order, so any prefix of the read order can be
// the acked one: resuming from the position of record k must deliver every
// record after k, per shard as a contiguous run that continues exactly after
// that shard's last record in the prefix, with no record of the prefix again.
func TestResumeProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		nShards := rapid.IntRange(1, 6).Draw(t, "nShards")
		perShard := map[string][]string{}
		var ids []string
		var total int
		for i := 0; i < nShards; i++ {
			id := fmt.Sprintf("shardId-%012d", i)
			ids = append(ids, id)
			n := rapid.IntRange(0, 10).Draw(t, "n")
			perShard[id] = genSequenceNumbers(t, id, n)
			total += n
		}

		// Read order: an interleaving that keeps each shard's own order.
		next := map[string]int{}
		var order []recordOf
		for len(order) < total {
			var open []string
			for _, id := range ids {
				if next[id] < len(perShard[id]) {
					open = append(open, id)
				}
			}
			id := rapid.SampledFrom(open).Draw(t, "next shard")
			order = append(order, recordOf{shard: id, seq: perShard[id][next[id]]})
			next[id]++
		}

		// Positions as Read builds them, one per record.
		tr := newTracker(newPosition())
		positions := make([]opencdc.Position, len(order))
		for i, r := range order {
			if err := tr.advance(r.shard, r.seq); err != nil {
				t.Fatalf("advance: %v", err)
			}
			positions[i] = tr.encode()
		}

		// Monotonic: a shard's sequence number never goes back along the read
		// order.
		last := map[string]*big.Int{}
		for i := range order {
			d, err := decodePosition(positions[i])
			if err != nil {
				t.Fatal(err)
			}
			for id, sp := range d.pos.Shards {
				cur, _ := parseSequenceNumber(sp.SequenceNumber)
				if prev := last[id]; prev != nil && cur.Cmp(prev) < 0 {
					t.Fatalf("shard %s moved back at record %d", id, i)
				}
				last[id] = cur
			}
		}

		// Resume from any prefix.
		if len(order) == 0 {
			return
		}
		cut := rapid.IntRange(0, len(order)-1).Draw(t, "cut")
		now := time.Now()
		st, err := resolvePosition(shardsOf(ids...), positions[cut], false, true, now, &now)
		if err != nil {
			t.Fatal(err)
		}

		delivered := map[recordOf]int{}
		for _, r := range order[:cut+1] {
			delivered[r]++
		}
		// What the resumed source reads: per shard, the records after the
		// shard's sequence number, or the whole shard when it has no entry.
		for _, id := range ids {
			var resumed []string
			// where the source subscribes this shard on resume
			start := startFor(id, st, true, false)
			for _, seq := range perShard[id] {
				if start.Type == types.ShardIteratorTypeTrimHorizon {
					resumed = append(resumed, seq)
					continue
				}
				if start.Type != types.ShardIteratorTypeAtSequenceNumber {
					t.Fatalf("unexpected start %s for shard %s", start.Type, id)
				}
				// The subscription starts AT the shard's last delivered record,
				// which must exist for verifyResume to pass; the listener drops
				// it, so only the records after it are read.
				if !slices.Contains(perShard[id], *start.SequenceNumber) {
					t.Fatalf("shard %s resumes at %s, which is not one of its records", id, *start.SequenceNumber)
				}
				a, _ := parseSequenceNumber(seq)
				b, _ := parseSequenceNumber(*start.SequenceNumber)
				if a.Cmp(b) > 0 {
					resumed = append(resumed, seq)
				}
			}
			for _, seq := range resumed {
				delivered[recordOf{shard: id, seq: seq}]++
			}

			// contiguous suffix: what was not delivered before the cut is
			// exactly what is read now
			var wantSuffix []string
			for _, r := range order[cut+1:] {
				if r.shard == id {
					wantSuffix = append(wantSuffix, r.seq)
				}
			}
			if strings.Join(resumed, ",") != strings.Join(wantSuffix, ",") {
				t.Fatalf("shard %s resumed %v, want %v (cut %d, position %s)", id, resumed, wantSuffix, cut, positions[cut])
			}
		}

		// Every record is delivered, none twice.
		var bad []string
		for _, r := range order {
			if delivered[r] != 1 {
				bad = append(bad, fmt.Sprintf("%s/%s x%d", r.shard, r.seq, delivered[r]))
			}
		}
		sort.Strings(bad)
		if len(bad) > 0 {
			t.Fatalf("records not delivered exactly once: %v", bad)
		}
	})
}

func TestNewItems(t *testing.T) {
	items := func(seqs ...string) []bufferItem {
		var out []bufferItem
		for _, s := range seqs {
			out = append(out, bufferItem{shardID: "s-0", seq: s})
		}
		return out
	}
	seqsOf := func(in []bufferItem) []string {
		var out []string
		for _, i := range in {
			out = append(out, i.seq)
		}
		return out
	}

	is := is.New(t)
	var last *big.Int

	kept, repeated, err := newItems(items("9", "10"), &last)
	is.NoErr(err)
	is.Equal(seqsOf(kept), []string{"9", "10"})
	is.Equal(repeated, 0)

	// the same record sent again, and an older one: dropped
	kept, repeated, err = newItems(items("10", "9", "11"), &last)
	is.NoErr(err)
	is.Equal(seqsOf(kept), []string{"11"})
	is.Equal(repeated, 2)

	kept, repeated, err = newItems(items("11"), &last)
	is.NoErr(err)
	is.Equal(len(kept), 0)
	is.Equal(repeated, 1)

	_, _, err = newItems(items("abc"), &last)
	is.True(err != nil)
}

// v022Parsed is the shape connector v0.2.2 parses.
type v022Parsed struct {
	SequenceNumber string `json:"sequenceNumber"`
	ShardID        string `json:"shardId"`
}

// v022ParsePosition is the position parsing of connector v0.2.2, copied from
// the tag (source/source.go, parsePosition and kinesisPosition).
func v022ParsePosition(pos opencdc.Position) (v022Parsed, error) {
	var kinPos v022Parsed
	err := json.Unmarshal(pos, &kinPos)
	if err != nil {
		return kinPos, fmt.Errorf("failed to parse sdk position: %w", err)
	}
	return kinPos, nil
}

// Downgrading to 0.2.x must fail on the client when it reads a 0.3.0 position,
// not depend on the service rejecting an empty sequence number.
func TestPosition_V022CannotParseV1Position(t *testing.T) {
	is := is.New(t)

	// sanity: v0.2.2 reads its own position
	got, err := v022ParsePosition(v022Position(t))
	is.NoErr(err)
	is.True(got.SequenceNumber != "")

	tr := newTracker(newPosition())
	is.NoErr(tr.advance("s-0", "5"))
	enc := tr.encode()
	_, err = v022ParsePosition(enc)
	is.True(err != nil)

	// and 0.3.0 still reads it
	d, err := decodePosition(enc)
	is.NoErr(err)
	is.Equal(d.pos.Shards["s-0"].SequenceNumber, "5")

	// every encoding path carries the guard, an empty position included
	_, err = v022ParsePosition(newPosition().encode())
	is.True(err != nil)
}
