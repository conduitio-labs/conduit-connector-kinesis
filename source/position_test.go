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
		{
			name:       "0.3.1 continuation and verified time",
			in:         `{"version":1,"serverHorizonAt":"2026-12-22T10:00:00Z","shards":{"s-0":{"sequenceNumber":"4","continuationSequenceNumber":"9","verifiedAt":"2026-12-22T10:00:00Z"},"s-1":{"continuationSequenceNumber":"7","verifiedAt":"2026-12-22T10:00:00Z"}}}`,
			wantShards: 2,
		},
		{name: "continuation without verified time", in: `{"version":1,"shards":{"s-0":{"continuationSequenceNumber":"7"}}}`, wantCode: CodePositionInvalid},
		{name: "invalid continuation", in: `{"version":1,"shards":{"s-0":{"continuationSequenceNumber":"x","verifiedAt":"2026-12-22T10:00:00Z"}}}`, wantCode: CodePositionInvalid},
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
		st, err := resolvePosition(shardsOf("s-0", "s-1"), nil, false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		is.True(st.fresh)
		is.True(st.pos.ServerStartedAt == nil)
	})
	t.Run("no position, from latest records when it started", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0"), nil, true, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		is.Equal(*st.pos.ServerStartedAt, now)
	})
	t.Run("no position, from latest, host clock ahead of AWS: anchored on AWS's clock", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0"), nil, true, true, now.Add(time.Hour), expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		is.Equal(*st.pos.ServerStartedAt, now)
	})
	t.Run("no position, from the oldest record, records AWS's time", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0"), nil, false, true, now.Add(time.Hour), expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		is.True(st.pos.ServerStartedAt == nil)
		is.Equal(*st.pos.ServerHorizonAt, now)
		// without it there is no time, and the start is not refused
		st, err = resolvePosition(shardsOf("s-0"), nil, false, true, now, expiry{retention: 24 * time.Hour})
		is.NoErr(err)
		is.True(st.pos.ServerHorizonAt == nil)
	})
	t.Run("continuation within retention: resume after it", func(t *testing.T) {
		is := is.New(t)
		raw := opencdc.Position(`{"version":1,"shards":{"s-0":{"sequenceNumber":"5","continuationSequenceNumber":"9","verifiedAt":"2026-12-01T09:00:00Z"}}}`)
		st, err := resolvePosition(shardsOf("s-0"), raw, false, false, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		start := startFor("s-0", st, true, false)
		is.Equal(start.Type, types.ShardIteratorTypeAfterSequenceNumber)
		is.Equal(*start.SequenceNumber, "9")
	})
	t.Run("continuation past retention: resume at the last record", func(t *testing.T) {
		is := is.New(t)
		raw := opencdc.Position(`{"version":1,"shards":{"s-0":{"sequenceNumber":"5","continuationSequenceNumber":"9","verifiedAt":"2026-11-29T09:00:00Z"}}}`)
		st, err := resolvePosition(shardsOf("s-0"), raw, false, false, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		start := startFor("s-0", st, true, false)
		is.Equal(start.Type, types.ShardIteratorTypeAtSequenceNumber)
		is.Equal(*start.SequenceNumber, "5")
	})
	t.Run("continuation past retention, no record: refused", func(t *testing.T) {
		is := is.New(t)
		raw := opencdc.Position(`{"version":1,"shards":{"s-0":{"continuationSequenceNumber":"9","verifiedAt":"2026-11-29T09:00:00Z"}}}`)
		_, err := resolvePosition(shardsOf("s-0"), raw, false, false, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodePositionExpired)
	})
	t.Run("no position, from latest, no AWS time: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), nil, true, true, now, expiry{retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeServerTimeUnavailable)
	})
	t.Run("0.3.0 host-clock startedAt is not trusted", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0", "s-1"),
			opencdc.Position(`{"version":1,"startedAt":"2026-12-01T10:00:00Z","shards":{"s-0":{"sequenceNumber":"5"}}}`), true, false, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		is.True(st.pos.ServerStartedAt == nil)
		is.Equal(startFor("s-1", st, true, true).Type, types.ShardIteratorTypeTrimHorizon)
	})
	t.Run("no position, from latest, connector has run before: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), nil, true, false, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeStartPositionLost)
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.ConfigPath, "startFromLatest")
		is.True(strings.Contains(pe.Fix, "startFromLatest to false"))
	})
	t.Run("empty position counts as no position", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), opencdc.Position{}, true, false, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeStartPositionLost)
	})
	t.Run("no position, from the trim horizon, connector has run before: re-reads", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-0"), nil, false, false, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		is.True(st.fresh)
	})
	t.Run("v0.2.2 position, one shard: migrated", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("shardId-000000000000"), legacy, false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		is.Equal(st.pos.Shards["shardId-000000000000"].SequenceNumber,
			"49681356009723455645921979218468789677022021613959249922")
		is.Equal(len(st.pos.Shards), 1)
	})
	t.Run("v0.2.2 position, several shards: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("shardId-000000000000", "shardId-000000000001"), legacy, false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeLegacyPositionAmbiguous)
		var pe *PositionError
		is.True(errors.As(err, &pe))
		is.Equal(pe.ConfigPath, "streamName")
		is.True(strings.Contains(pe.Fix, "startFromLatest"))
	})
	t.Run("v0.2.2 position, stream with a closed parent: refused", func(t *testing.T) {
		is := is.New(t)
		// one open shard plus its closed parent is still two shards
		_, err := resolvePosition(shardsOf("shardId-000000000000", "shardId-000000000001"), legacy, false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeLegacyPositionAmbiguous)
	})
	t.Run("v0.2.2 position, other shard: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("shardId-000000000007"), legacy, false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeLegacyPositionShardMismatch)
	})
	t.Run("shard gone from the stream, not drained: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-1"),
			opencdc.Position(`{"version":1,"shards":{"s-0":{"sequenceNumber":"5"},"s-1":{"sequenceNumber":"7"}}}`), false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeShardMissing)
	})
	t.Run("drained shard gone from the stream: pruned", func(t *testing.T) {
		is := is.New(t)
		st, err := resolvePosition(shardsOf("s-1"),
			opencdc.Position(`{"version":1,"shards":{"s-0":{"sequenceNumber":"5","done":true},"s-1":{"sequenceNumber":"7"}}}`), false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.NoErr(err)
		_, kept := st.pos.Shards["s-0"]
		is.True(!kept)
		is.Equal(st.pos.Shards["s-1"].SequenceNumber, "7")
	})
	t.Run("unknown version: refused", func(t *testing.T) {
		is := is.New(t)
		_, err := resolvePosition(shardsOf("s-0"), opencdc.Position(`{"version":9,"shards":{}}`), false, true, now, expiry{now: &now, retention: 24 * time.Hour})
		is.Equal(errCode(err), CodePositionVersionUnsupported)
	})
}

func TestStartFor(t *testing.T) {
	startedAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	withProgress := resumeState{pos: position{Version: 1, Shards: map[string]shardPosition{"s-0": {SequenceNumber: "42"}}}}
	resumedLatest := resumeState{pos: position{Version: 1, ServerStartedAt: &startedAt, Shards: map[string]shardPosition{"s-0": {SequenceNumber: "42"}}}}
	contShards := map[string]shardPosition{"s-0": {SequenceNumber: "42", Continuation: "50", VerifiedAt: &startedAt}}
	withContinuation := resumeState{pos: position{Version: 1, Shards: contShards}, afterContinuation: map[string]bool{"s-0": true}}
	staleContinuation := resumeState{pos: position{Version: 1, Shards: contShards}, afterContinuation: map[string]bool{"s-0": false}}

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
		{name: "shard with a continuation within retention resumes after it", shard: "s-0", st: withContinuation, initial: true, want: types.ShardIteratorTypeAfterSequenceNumber, wantSeq: "50"},
		{name: "shard with a continuation past retention resumes at its last record", shard: "s-0", st: staleContinuation, initial: true, want: types.ShardIteratorTypeAtSequenceNumber, wantSeq: "42"},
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
		is.NoErr(tr.advance("s-0", "9", nil))
		is.NoErr(tr.advance("s-0", "10", nil)) // numeric, not lexicographic
		is.Equal(errCode(tr.advance("s-0", "10", nil)), CodePositionRegression)
		is.Equal(errCode(tr.advance("s-0", "9", nil)), CodePositionRegression)
		is.NoErr(tr.advance("s-1", "3", nil)) // another shard has its own sequence
		is.Equal(tr.pos.Shards["s-0"].SequenceNumber, "10")
	})
	t.Run("a drained shard takes no more records", func(t *testing.T) {
		is := is.New(t)
		tr := newTracker(newPosition())
		is.NoErr(tr.advance("s-0", "9", nil))
		tr.markDone("s-0", nil)
		is.Equal(errCode(tr.advance("s-0", "11", nil)), CodePositionRegression)
		is.Equal(tr.pos.Shards["s-0"], shardPosition{SequenceNumber: "9", Done: true})
	})
	t.Run("continuation numbers", func(t *testing.T) {
		is := is.New(t)
		t1 := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
		t2 := t1.Add(5 * time.Minute)
		tr := newTracker(newPosition())
		is.NoErr(tr.advance("s-0", "9", &t1))
		tr.continueAt("s-0", "12", t2)
		is.Equal(tr.pos.Shards["s-0"], shardPosition{SequenceNumber: "9", Continuation: "12", VerifiedAt: &t2})
		// one behind what the shard has is ignored: the resume point never moves back
		tr.continueAt("s-0", "11", t2.Add(time.Minute))
		tr.continueAt("s-0", "8", t2.Add(time.Minute))
		is.Equal(tr.pos.Shards["s-0"].Continuation, "12")
		is.Equal(*tr.pos.Shards["s-0"].VerifiedAt, t2)
		// a record at or before it breaks what it promised
		is.Equal(errCode(tr.advance("s-0", "12", &t2)), CodePositionRegression)
		// a record after it replaces it; the verified time never goes back
		is.NoErr(tr.advance("s-0", "13", &t1))
		is.Equal(tr.pos.Shards["s-0"], shardPosition{SequenceNumber: "13", VerifiedAt: &t2})
		// a shard with no record yet
		tr.continueAt("s-1", "4", t1)
		is.Equal(tr.pos.Shards["s-1"], shardPosition{Continuation: "4", VerifiedAt: &t1})
		tr.continueAt("s-1", "0", t2) // localstack's "0" is no sequence number
		is.Equal(tr.pos.Shards["s-1"].Continuation, "4")
		// done drops the continuation and keeps the time for the children
		tr.markDone("s-1", &t2)
		is.Equal(tr.pos.Shards["s-1"], shardPosition{Done: true, VerifiedAt: &t2})
		tr.continueAt("s-1", "40", t2)
		is.Equal(tr.pos.Shards["s-1"].Continuation, "")
		// round trip
		d, err := decodePosition(tr.encode())
		is.NoErr(err)
		is.Equal(d.pos.Shards["s-0"].VerifiedAt.Equal(t2), true)
	})
	t.Run("an encoded position is a copy", func(t *testing.T) {
		is := is.New(t)
		tr := newTracker(newPosition())
		is.NoErr(tr.advance("s-0", "1", nil))
		first := tr.encode()
		is.NoErr(tr.advance("s-0", "2", nil))
		d, err := decodePosition(first)
		is.NoErr(err)
		is.Equal(d.pos.Shards["s-0"].SequenceNumber, "1")
	})
}

// Only a refused sequence number is kinesis.position_expired. A consumer,
// stream or shard that Kinesis does not know needs another remedy than a
// position reset.
func TestSubscribeError(t *testing.T) {
	is := is.New(t)
	seq := aws.String("5")
	rnf := func(msg string) error { return &types.ResourceNotFoundException{Message: aws.String(msg)} }

	err := subscribeError("s-0", seq, fmt.Errorf("wrapped: %w", &types.InvalidArgumentException{Message: aws.String("too old")}))
	is.Equal(errCode(err), CodePositionExpired)
	// localstack's wording for an unknown sequence number
	is.Equal(errCode(subscribeError("s-0", seq, rnf("Unable to find record with provided SequenceNumber 5"))), CodePositionExpired)

	is.Equal(errCode(subscribeError("s-0", seq, rnf("Consumer arn:aws:kinesis:us-east-1:1:stream/s/consumer/c:1 not found."))), CodeConsumerNotFound)
	is.Equal(errCode(subscribeError("s-0", nil, rnf("Unable to find stream for stream consumer arn:..."))), CodeConsumerNotFound)
	is.Equal(errCode(subscribeError("s-0", seq, rnf("Shard shardId-000000000000 in stream s under account 1 does not exist"))), CodeResourceNotFound)
	is.Equal(errCode(subscribeError("s-0", nil, rnf("Stream s under account 1 not found."))), CodeResourceNotFound)

	// without a sequence number in the request, an invalid argument is not
	// about a position
	invalid := &types.InvalidArgumentException{Message: aws.String("bad")}
	is.Equal(subscribeError("s-0", nil, invalid), error(invalid))

	// anything else (throttling, network) is not a position problem
	other := errors.New("connection reset")
	is.Equal(subscribeError("s-0", seq, other), other)
}

// A saved continuation number is resumed after only while no record after it
// can have expired. Past that, a shard falls back to its last record (which
// its listener verifies), and a shard without one stops.
func TestContinuationKept(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	exp := expiry{now: &now, retention: 24 * time.Hour}
	fresh := now.Add(-23 * time.Hour)
	stale := now.Add(-24*time.Hour + expiryMargin - time.Second)

	t.Run("within retention", func(t *testing.T) {
		is := is.New(t)
		after, err := continuationKept("s-0", shardPosition{Continuation: "9", VerifiedAt: &fresh}, exp)
		is.NoErr(err)
		is.True(after)
	})
	t.Run("past retention, with a record: resume at the record", func(t *testing.T) {
		is := is.New(t)
		after, err := continuationKept("s-0", shardPosition{SequenceNumber: "5", Continuation: "9", VerifiedAt: &stale}, exp)
		is.NoErr(err)
		is.True(!after)
	})
	t.Run("past retention, without a record: stop", func(t *testing.T) {
		is := is.New(t)
		_, err := continuationKept("s-0", shardPosition{Continuation: "9", VerifiedAt: &stale}, exp)
		is.Equal(errCode(err), CodePositionExpired)
	})
	t.Run("no AWS time, with a record: resume at the record", func(t *testing.T) {
		is := is.New(t)
		after, err := continuationKept("s-0", shardPosition{SequenceNumber: "5", Continuation: "9", VerifiedAt: &fresh}, expiry{retention: 24 * time.Hour})
		is.NoErr(err)
		is.True(!after)
	})
	t.Run("no AWS time, without a record: stop", func(t *testing.T) {
		is := is.New(t)
		_, err := continuationKept("s-0", shardPosition{Continuation: "9", VerifiedAt: &fresh}, expiry{retention: 24 * time.Hour})
		is.Equal(errCode(err), CodeServerTimeUnavailable)
	})
}

// A shard without progress starts at TRIM_HORIZON or at the start anchor. When
// records it has to read can be older than what the stream keeps, it stops.
func TestCheckRetained(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	exp := expiry{now: &now, retention: 24 * time.Hour}
	start := types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}

	is := is.New(t)
	is.NoErr(checkRetained("s-1", start, now.Add(-23*time.Hour), exp))
	is.Equal(errCode(checkRetained("s-1", start, now.Add(-25*time.Hour), exp)), CodePositionExpired)
	// inside the margin counts as expired
	is.Equal(errCode(checkRetained("s-1", start, now.Add(-24*time.Hour+time.Minute), exp)), CodePositionExpired)
	// a longer retention keeps it
	is.NoErr(checkRetained("s-1", start, now.Add(-25*time.Hour), expiry{now: &now, retention: 48 * time.Hour}))
	// no AWS time: cannot be checked
	is.Equal(errCode(checkRetained("s-1", start, now, expiry{retention: 24 * time.Hour})), CodeServerTimeUnavailable)
}

// The records a shard without progress has to read arrived no earlier than:
// for a child shard, its parents' verified time; otherwise when the pipeline
// first started, or when the format existed; and never before the start
// anchor of a pipeline that started from LATEST.
func TestRetainedSince(t *testing.T) {
	is := is.New(t)
	started := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	before, after := started.Add(-48*time.Hour), started.Add(48*time.Hour)
	none := func(string) *time.Time { return nil }
	parentAt := func(at time.Time) func(string) *time.Time {
		return func(id string) *time.Time {
			if id == "s-1" {
				return &at
			}
			return nil
		}
	}
	root := types.Shard{ShardId: aws.String("s-1")}
	child := types.Shard{ShardId: aws.String("s-2"), ParentShardId: aws.String("s-0"), AdjacentParentShardId: aws.String("s-1")}

	is.Equal(retainedSince(root, newPosition(), none), positionFormatSince)
	is.Equal(retainedSince(child, newPosition(), none), positionFormatSince)

	latest := newPosition()
	latest.ServerStartedAt = &started
	is.Equal(retainedSince(root, latest, none), started.Add(-anchorMargin))
	is.Equal(retainedSince(child, latest, parentAt(after)), after)
	// records from before the anchor are not read
	is.Equal(retainedSince(child, latest, parentAt(before)), started.Add(-anchorMargin))

	oldest := newPosition()
	oldest.ServerHorizonAt = &started
	is.Equal(retainedSince(root, oldest, none), started)
	is.Equal(retainedSince(child, oldest, parentAt(after)), after)
	// a child's records can be older than the start; its parent says how old
	is.Equal(retainedSince(child, oldest, parentAt(before)), before)
	is.Equal(retainedSince(child, oldest, none), started)
}

// Positions written by connector v0.3.0 (captured from runs against
// localstack): shard 0 has a record, shard 1 has no entry. v0.3.0 has no AWS
// time, so the shard without progress is checked against positionFormatSince:
// it resumes while that is within the retention period and stops after.
func TestUpgradeFromV030Position(t *testing.T) {
	for _, file := range []string{"testdata/v0.3.0-position-latest.json", "testdata/v0.3.0-position-oldest.json"} {
		t.Run(file, func(t *testing.T) {
			is := is.New(t)
			b, err := os.ReadFile(file)
			is.NoErr(err)
			raw := opencdc.Position(strings.TrimSpace(string(b)))
			listing := shardsOf("shardId-000000000000", "shardId-000000000001")

			for _, latest := range []bool{true, false} {
				within := positionFormatSince.Add(20 * time.Hour)
				st, err := resolvePosition(listing, raw, latest, false, within, expiry{now: &within, retention: 24 * time.Hour})
				is.NoErr(err)
				is.True(st.pos.ServerStartedAt == nil) // v0.3.0's host-clock startedAt is not trusted

				start := startFor("shardId-000000000000", st, true, latest)
				is.Equal(start.Type, types.ShardIteratorTypeAtSequenceNumber)
				start = startFor("shardId-000000000001", st, true, latest)
				is.Equal(start.Type, types.ShardIteratorTypeTrimHorizon)

				since := retainedSince(listing[1], st.pos, func(string) *time.Time { return nil })
				is.Equal(since, positionFormatSince)
				is.NoErr(checkRetained("shardId-000000000001", start, since, expiry{now: &within, retention: 24 * time.Hour}))
				past := positionFormatSince.Add(25 * time.Hour)
				is.Equal(errCode(checkRetained("shardId-000000000001", start, since, expiry{now: &past, retention: 24 * time.Hour})), CodePositionExpired)
			}
		})
	}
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
			if err := tr.advance(r.shard, r.seq, nil); err != nil {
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
		st, err := resolvePosition(shardsOf(ids...), positions[cut], false, true, now, expiry{now: &now, retention: 24 * time.Hour})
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
	is.NoErr(tr.advance("s-0", "5", nil))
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
