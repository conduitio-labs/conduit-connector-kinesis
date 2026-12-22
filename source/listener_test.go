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
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/smithy-go/eventstream"
	"github.com/conduitio-labs/conduit-connector-kinesis/common"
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
	return startListenerAt(t, state, types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon})
}

// startListenerAt is startListener with the position the subscription started
// at.
func startListenerAt(t *testing.T, state position, start types.StartingPosition) (*Source, *fakeEvents) {
	t.Helper()
	return startListenerSub(t, state, start, nil)
}

// startListenerSub is startListenerAt with the AWS time the subscription
// started at.
func startListenerSub(t *testing.T, state position, start types.StartingPosition, subAt *time.Time) (*Source, *fakeEvents) {
	t.Helper()
	return startListenerOpen(t, state, start, subAt, subAt)
}

// startListenerOpen starts a listener whose subscription started at subAt and
// whose shard was listed open at openAt (nil: closed or unknown).
func startListenerOpen(t *testing.T, state position, start types.StartingPosition, subAt, openAt *time.Time) (*Source, *fakeEvents) {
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
		return s.listenShard(ctx, "s-0", stream, start, subAt, openAt)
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

func childShardsEvent() types.SubscribeToShardEventStream {
	ev := &types.SubscribeToShardEventStreamMemberSubscribeToShardEvent{}
	ev.Value.ChildShards = []types.ChildShard{{ShardId: aws.String("s-1"), ParentShards: []string{"s-0"}}}
	return ev
}

// A resume starts AT the saved record. When Kinesis delivers it first, nothing
// between it and the next record can have expired; the record itself was
// delivered before and is dropped.
func TestListenShard_ResumeRecordVerified(t *testing.T) {
	is := is.New(t)
	saved := newPosition()
	saved.Shards["s-0"] = shardPosition{SequenceNumber: "100"}
	s, feed := startListenerAt(t, saved, atRecord("100"))

	empty := &types.SubscribeToShardEventStreamMemberSubscribeToShardEvent{}
	empty.Value.ContinuationSequenceNumber = aws.String("100")
	feed.ch <- empty                       // an event without records proves nothing yet
	feed.ch <- eventOf("99", "100", "101") // localstack can start one record early
	got, err := readWithin(t, s)
	is.NoErr(err)
	is.Equal(got, "d-101")
}

// A resume whose first record is not the saved one means Kinesis started
// somewhere else, for instance at the oldest record it still has after the
// saved one expired. Records in between may be gone: fail closed instead of
// delivering record 250.
func TestListenShard_ResumeRecordClamped(t *testing.T) {
	is := is.New(t)
	saved := newPosition()
	saved.Shards["s-0"] = shardPosition{SequenceNumber: "100"}
	s, feed := startListenerAt(t, saved, atRecord("100"))

	feed.ch <- eventOf("250", "251")
	_, err := readWithin(t, s)
	is.Equal(errCode(err), CodePositionExpired)
}

// A closed shard that ends without the resume record: the record and possibly
// those after it expired. The shard must not be marked drained.
func TestListenShard_ResumeRecordMissingAtShardEnd(t *testing.T) {
	is := is.New(t)
	saved := newPosition()
	saved.Shards["s-0"] = shardPosition{SequenceNumber: "100"}
	s, feed := startListenerAt(t, saved, atRecord("100"))
	s.client = fakeKinesis(t, nil)

	feed.ch <- childShardsEvent()
	_, err := readWithin(t, s)
	is.Equal(errCode(err), CodePositionExpired)
}

// fakeKinesis is a Kinesis client backed by a test server that answers the
// JSON operations the source uses outside of subscriptions. GetRecords returns
// records (sequence numbers) and then the end of a closed shard.
func fakeKinesis(t *testing.T, records []string) *kinesis.Client {
	t.Helper()
	return fakeKinesisAt(t, records, nil, `{"Shards":[]}`)
}

// fakeKinesisAt is fakeKinesis with a Date header (date; the real time when
// nil) and a ListShards response body.
func fakeKinesisAt(t *testing.T, records []string, date *time.Time, listShards string) *kinesis.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		if date != nil {
			w.Header().Set("Date", date.UTC().Format(http.TimeFormat))
		}
		switch target := r.Header.Get("X-Amz-Target"); {
		case strings.HasSuffix(target, ".GetShardIterator"):
			_, _ = io.WriteString(w, `{"ShardIterator":"it-1"}`)
		case strings.HasSuffix(target, ".GetRecords"):
			var recs []string
			for _, seq := range records {
				recs = append(recs, fmt.Sprintf(`{"SequenceNumber":%q,"PartitionKey":"k","Data":"ZA=="}`, seq))
			}
			_, _ = io.WriteString(w, `{"Records":[`+strings.Join(recs, ",")+`],"MillisBehindLatest":0}`)
		case strings.HasSuffix(target, ".ListShards"):
			_, _ = io.WriteString(w, listShards)
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"__type":"InvalidArgumentException","message":"unexpected `+target+`"}`)
		}
	}))
	t.Cleanup(srv.Close)
	client, err := common.NewClient(context.Background(), srv.Client(), common.Config{
		AWSRegion:          "us-east-1",
		AWSAccessKeyID:     "accesskeymock",
		AWSSecretAccessKey: "accesssecretmock",
		AWSURL:             srv.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// A subscription that resumed AT a record ended without delivering anything,
// and the shard turns out to be closed with nothing at or after that record:
// the record expired, and possibly records after it. Marking the shard drained
// would read on with its children and lose them.
func TestOnStreamEnded_ResumeRecordMissingFromClosedShard(t *testing.T) {
	is := is.New(t)
	s := newSource()
	s.tomb = &tomb.Tomb{}
	s.trk = newTracker(newPosition())
	s.client = fakeKinesis(t, nil)
	stream := kinesis.NewSubscribeToShardEventStream(func(es *kinesis.SubscribeToShardEventStream) {
		es.Reader = &fakeEvents{ch: make(chan types.SubscribeToShardEventStream)}
	})
	notStopped := func() bool { return false }

	finished, err := s.onStreamEnded(context.Background(), "s-0", stream, atRecord("100"), "100", 0, nil, notStopped)
	is.True(finished)
	is.Equal(errCode(err), CodePositionExpired)

	// Once the resume record was seen, the same check from AFTER it finds a
	// drained shard: that is the normal end of a closed shard.
	finished, err = s.onStreamEnded(context.Background(), "s-0", stream, atRecord("100"), "", 0, nil, notStopped)
	is.True(finished)
	is.NoErr(err)

	// A record found at the resume point is checked by the next subscription.
	s.client = fakeKinesis(t, []string{"100"})
	finished, err = s.onStreamEnded(context.Background(), "s-0", stream, atRecord("100"), "100", 0, nil, notStopped)
	is.True(!finished)
	is.NoErr(err)
}

// emptyEvent is an event without records with a continuation number and
// MillisBehindLatest (nil when mbl is negative).
func emptyEvent(cont string, mbl int64) types.SubscribeToShardEventStream {
	ev := &types.SubscribeToShardEventStreamMemberSubscribeToShardEvent{}
	ev.Value.ContinuationSequenceNumber = aws.String(cont)
	if mbl >= 0 {
		ev.Value.MillisBehindLatest = aws.Int64(mbl)
	}
	return ev
}

// drainBuffer lets Read take what the listener queued that is not a record (a
// continuation number), then returns once Read has nothing left.
func drainBuffer(t *testing.T, s *Source) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if rec, err := s.Read(ctx); err == nil {
		t.Fatalf("unexpected record %q", rec.Payload.After.Bytes())
	}
}

// An event without records that Kinesis sent while caught up with the shard
// reaches the position as the shard's continuation number, with the time the
// subscription started. Events that are behind, have no MillisBehindLatest or
// a number behind the last record do not.
func TestListenShard_ContinuationOnlyWhenCaughtUp(t *testing.T) {
	is := is.New(t)
	subAt := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	s, feed := startListenerSub(t, newPosition(), types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, &subAt)

	feed.ch <- eventOf("100")
	got, err := readWithin(t, s)
	is.NoErr(err)
	is.Equal(got, "d-100")

	feed.ch <- emptyEvent("120", 3000) // behind the tip
	feed.ch <- emptyEvent("130", -1)   // no MillisBehindLatest
	feed.ch <- emptyEvent("90", 0)     // behind the last record
	drainBuffer(t, s)
	is.Equal(s.trk.pos.Shards["s-0"].Continuation, "")

	feed.ch <- emptyEvent("150", 0)
	drainBuffer(t, s)
	is.Equal(s.trk.pos.Shards["s-0"].Continuation, "150")
	is.Equal(*s.trk.pos.Shards["s-0"].VerifiedAt, subAt)
}

// Without the subscription's time a continuation number cannot be checked
// against the retention period on a restart, so it is not saved.
func TestListenShard_ContinuationNeedsSubscriptionTime(t *testing.T) {
	is := is.New(t)
	s, feed := startListener(t, newPosition())

	feed.ch <- eventOf("100")
	_, err := readWithin(t, s)
	is.NoErr(err)
	feed.ch <- emptyEvent("150", 0)
	drainBuffer(t, s)
	is.Equal(s.trk.pos.Shards["s-0"].Continuation, "")
}

func TestCaughtUp(t *testing.T) {
	is := is.New(t)
	ev := func(cont string, mbl *int64, recs ...string) types.SubscribeToShardEvent {
		e := types.SubscribeToShardEvent{ContinuationSequenceNumber: aws.String(cont), MillisBehindLatest: mbl}
		for _, r := range recs {
			e.Records = append(e.Records, types.Record{SequenceNumber: aws.String(r)})
		}
		return e
	}
	last := big.NewInt(100)
	is.True(caughtUp(ev("150", aws.Int64(0)), "", last))
	is.True(caughtUp(ev("100", aws.Int64(0)), "", last))
	is.True(caughtUp(ev("150", aws.Int64(0)), "", nil))
	is.True(!caughtUp(ev("150", aws.Int64(1)), "", last))        // behind
	is.True(!caughtUp(ev("150", nil), "", last))                 // unknown
	is.True(!caughtUp(ev("150", aws.Int64(0), "101"), "", last)) // has records
	is.True(!caughtUp(ev("150", aws.Int64(0)), "100", last))     // resume record not verified yet
	is.True(!caughtUp(ev("99", aws.Int64(0)), "", last))         // behind the last record
	is.True(!caughtUp(ev("0", aws.Int64(0)), "", nil))           // localstack's "0"
	final := ev("150", aws.Int64(0))
	final.ChildShards = []types.ChildShard{{ShardId: aws.String("s-1")}}
	is.True(!upToDate(final, "")) // the final event of a closed shard
}

// openShardS0 is a ListShards response with shard s-0 open.
const openShardS0 = `{"Shards":[{"ShardId":"s-0","HashKeyRange":{"StartingHashKey":"0","EndingHashKey":"1"},` +
	`"SequenceNumberRange":{"StartingSequenceNumber":"1"}}]}`

func TestRenewalFromContinuation(t *testing.T) {
	is := is.New(t)
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	after := types.StartingPosition{Type: types.ShardIteratorTypeAfterSequenceNumber, SequenceNumber: aws.String("150")}
	fresh := now.Add(-23 * time.Hour)
	stale := now.Add(-24*time.Hour + time.Minute) // inside the 5-minute margin
	last := big.NewInt(100)

	got, err := renewalFromContinuation("s-0", after, &fresh, last, &now, 24*time.Hour)
	is.NoErr(err)
	is.Equal(got, after)

	// too old: renew AT the last record, which the subscription verifies
	got, err = renewalFromContinuation("s-0", after, &stale, last, &now, 24*time.Hour)
	is.NoErr(err)
	is.Equal(got, atRecord("100"))
	// no time to check with: the same
	got, err = renewalFromContinuation("s-0", after, &fresh, last, nil, 24*time.Hour)
	is.NoErr(err)
	is.Equal(got, atRecord("100"))
	got, err = renewalFromContinuation("s-0", after, nil, last, &now, 24*time.Hour)
	is.NoErr(err)
	is.Equal(got, atRecord("100"))

	// and without a record to fall back to, stop
	_, err = renewalFromContinuation("s-0", after, &stale, nil, &now, 24*time.Hour)
	is.Equal(errCode(err), CodePositionExpired)
	_, err = renewalFromContinuation("s-0", after, nil, nil, &now, 24*time.Hour)
	is.Equal(errCode(err), CodePositionExpired)
	_, err = renewalFromContinuation("s-0", after, &fresh, nil, nil, 24*time.Hour)
	is.Equal(errCode(err), CodeServerTimeUnavailable)
}

// A listener moved its resume point to a continuation number, then could not
// hand anything on for longer than the retention period (a stalled Read).
// When its subscription ends, Kinesis's clock (the ListShards Date) shows the
// continuation number is too old: records after it may have expired, and
// Kinesis would serve a subscription after it from its oldest record without
// an error. With no record to fall back to, the listener fails closed.
func TestListenShard_StalledRenewalFromContinuation(t *testing.T) {
	is := is.New(t)
	subAt := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	later := subAt.Add(25 * time.Hour)
	s, feed := startListenerSub(t, newPosition(), types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, &subAt)
	s.client = fakeKinesisAt(t, nil, &later, openShardS0)
	s.now = func() time.Time { return later } // both clocks moved: no skew
	s.retention = 24 * time.Hour

	feed.ch <- emptyEvent("150", 0) // caught up: resume after 150
	drainBuffer(t, s)
	is.Equal(s.trk.pos.Shards["s-0"].Continuation, "150")

	close(feed.ch) // the subscription ends, 25 hours later by AWS's clock
	_, err := readWithin(t, s)
	is.Equal(errCode(err), CodePositionExpired)
}

// The final event of a closed shard (ChildShards, MillisBehindLatest 0) of a
// subscription that started after the split (the shard was listed closed,
// openAt nil) must not move the shard's verified time, which its child shards
// are checked with, to the subscription's start: the children's records
// arrived before that.
func TestListenShard_FinalEventKeepsParentTime(t *testing.T) {
	is := is.New(t)
	savedAt := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	subAt := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	saved := newPosition()
	saved.Shards["s-0"] = shardPosition{SequenceNumber: "100", VerifiedAt: &savedAt}
	s, feed := startListenerOpen(t, saved, types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, &subAt, nil)
	s.client = fakeKinesis(t, nil)

	final := &types.SubscribeToShardEventStreamMemberSubscribeToShardEvent{}
	final.Value.ChildShards = []types.ChildShard{{ShardId: aws.String("s-1"), ParentShards: []string{"s-0"}}}
	final.Value.MillisBehindLatest = aws.Int64(0)
	feed.ch <- final
	drainBuffer(t, s)
	is.True(s.trk.pos.Shards["s-0"].Done)
	is.Equal(*s.parentVerifiedAt("s-0"), savedAt)
}

// Kinesis sends caught-up events (MillisBehindLatest 0) on a shard that was
// already closed, until its final event; seen on AWS, us-west-1, 2026-12-21
// (see the PR). For a subscription that started after the shard was listed
// closed (openAt nil) they say nothing about the children's records: the
// shard's verified time stays at its saved time, and no continuation number
// is saved.
func TestListenShard_ClosedShardCaughtUpKeepsTime(t *testing.T) {
	is := is.New(t)
	savedAt := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	subAt := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	saved := newPosition()
	saved.Shards["s-0"] = shardPosition{SequenceNumber: "100", VerifiedAt: &savedAt}
	s, feed := startListenerOpen(t, saved, types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, &subAt, nil)
	s.client = fakeKinesis(t, nil)

	feed.ch <- emptyEvent("150", 0)
	drainBuffer(t, s)
	is.Equal(s.trk.pos.Shards["s-0"].Continuation, "")

	feed.ch <- childShardsEvent()
	drainBuffer(t, s)
	is.Equal(*s.parentVerifiedAt("s-0"), savedAt)
}

// The host clock and the Date header are both used: the start anchor is the
// earlier of the two, and the retention checks and the times saved with
// continuation numbers take the Date header. When they disagree by more than
// anchorMargin, in either direction, one of them is wrong and the source stops
// with kinesis.clock_skew.
func TestCheckClockSkew(t *testing.T) {
	host := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		date time.Time
		want string
	}{
		{"host ahead", host.Add(-anchorMargin - time.Second), CodeClockSkew},
		{"Date ahead", host.Add(anchorMargin + time.Second), CodeClockSkew},
		{"host ahead within margin", host.Add(-anchorMargin), ""},
		{"Date ahead within margin", host.Add(anchorMargin), ""},
		{"equal", host, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			err := checkClockSkew(host, tc.date)
			is.Equal(errCode(err), tc.want)
			if tc.want != "" {
				// The message names both times and the difference.
				is.True(strings.Contains(err.Error(), host.Format(time.RFC3339)))
				is.True(strings.Contains(err.Error(), tc.date.Format(time.RFC3339)))
				is.True(strings.Contains(err.Error(), "5m1s"))
			}
		})
	}
}

// Every ListShards Date the source uses (start anchor, retention checks, the
// time a continuation number is saved with) comes from listShardsWithTime,
// which checks it against the host clock.
func TestListShardsWithTime_ClockSkew(t *testing.T) {
	host := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		date time.Time
		want string
	}{
		{"host ahead", host.Add(-6 * time.Minute), CodeClockSkew},
		{"Date ahead", host.Add(6 * time.Minute), CodeClockSkew},
		{"within margin", host.Add(4 * time.Minute), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			s := newSource()
			s.now = func() time.Time { return host }
			s.client = fakeKinesisAt(t, nil, &tc.date, openShardS0)
			_, now, err := s.listShardsWithTime(context.Background())
			is.Equal(errCode(err), tc.want)
			if tc.want == "" {
				is.NoErr(err)
				is.Equal(*now, tc.date)
			}
		})
	}
}

// A first start from LATEST on a host whose clock is ahead (or behind) the
// Date header by more than anchorMargin stops before the anchor is taken from
// either clock.
func TestResolveOpenPosition_ClockSkew(t *testing.T) {
	host := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		date time.Time
		want string
	}{
		{"host ahead", host.Add(-10 * time.Minute), CodeClockSkew},
		{"Date ahead", host.Add(10 * time.Minute), CodeClockSkew},
		{"within margin", host.Add(-4 * time.Minute), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			s := newSource()
			s.now = func() time.Time { return host }
			s.config.StartFromLatest = true
			s.firstRun = true
			s.retention = 24 * time.Hour
			s.client = fakeKinesisAt(t, nil, &tc.date, openShardS0)
			err := s.resolveOpenPosition(context.Background(), nil)
			is.Equal(errCode(err), tc.want)
			if tc.want == "" {
				is.NoErr(err)
				is.Equal(*s.state.pos.ServerStartedAt, tc.date)
			}
		})
	}
}

// A renewal lists the shards; the listing's Date is the time a continuation
// number of the next subscription is saved with, and the time the current
// one's age is checked against. A Date header 10 minutes ahead of the host
// clock stops the listener instead of renewing.
func TestListenShard_RenewalClockSkew(t *testing.T) {
	is := is.New(t)
	host := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	ahead := host.Add(10 * time.Minute)
	s, feed := startListenerSub(t, newPosition(), types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, &host)
	s.now = func() time.Time { return host }
	s.client = fakeKinesisAt(t, nil, &ahead, openShardS0)
	s.retention = 24 * time.Hour

	feed.ch <- emptyEvent("150", 0) // caught up: resume after 150
	drainBuffer(t, s)
	close(feed.ch) // the subscription ends; the renewal lists the shards
	_, err := readWithin(t, s)
	is.Equal(errCode(err), CodeClockSkew)
}

// fakeSubscribe is a Kinesis client whose ListShards answers with listDate and
// whose SubscribeToShard answers with subDate and an empty event stream.
func fakeSubscribe(t *testing.T, listDate, subDate time.Time) *kinesis.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch target := r.Header.Get("X-Amz-Target"); {
		case strings.HasSuffix(target, ".ListShards"):
			w.Header().Set("Content-Type", "application/x-amz-json-1.1")
			w.Header().Set("Date", listDate.UTC().Format(http.TimeFormat))
			_, _ = io.WriteString(w, openShardS0)
		case strings.HasSuffix(target, ".SubscribeToShard"):
			w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
			w.Header().Set("Date", subDate.UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusOK)
			// The initial response the SDK reads before it returns.
			msg := eventstream.Message{Payload: []byte("{}")}
			msg.Headers.Set(":message-type", eventstream.StringValue("event"))
			msg.Headers.Set(":event-type", eventstream.StringValue("initial-response"))
			msg.Headers.Set(":content-type", eventstream.StringValue("application/x-amz-json-1.1"))
			_ = eventstream.NewEncoder().Encode(w, msg)
		default:
			w.Header().Set("Content-Type", "application/x-amz-json-1.1")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"__type":"InvalidArgumentException","message":"unexpected `+target+`"}`)
		}
	}))
	t.Cleanup(srv.Close)
	client, err := common.NewClient(context.Background(), srv.Client(), common.Config{
		AWSRegion:          "us-east-1",
		AWSAccessKeyID:     "accesskeymock",
		AWSSecretAccessKey: "accesssecretmock",
		AWSURL:             srv.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// A SubscribeToShard response whose Date header is skewed while the ListShards
// Date is within the margin: subAt is the time the renewal check takes AWS's
// clock from, so the subscription is refused on its own Date.
func TestResubscribeShard_SubscribeDateSkew(t *testing.T) {
	host := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		subDate time.Time
		want    string
	}{
		{"host ahead", host.Add(-10 * time.Minute), CodeClockSkew},
		{"Date ahead", host.Add(10 * time.Minute), CodeClockSkew},
		{"within margin", host.Add(4 * time.Minute), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			s := newSource()
			s.now = func() time.Time { return host }
			client := fakeSubscribe(t, host, tc.subDate)
			s.client = client
			s.shardClients = map[string]*kinesis.Client{"s-0": client}
			s.consumerARN = aws.String("arn:aws:kinesis:us-east-1:000000000000:stream/s/consumer/c:1")

			// ListShards is in range.
			_, listAt, err := s.listShardsWithTime(context.Background())
			is.NoErr(err)
			is.Equal(*listAt, host)

			stream, subAt, err := s.resubscribeShard(context.Background(), "s-0", types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon})
			is.Equal(errCode(err), tc.want)
			if tc.want == "" {
				is.NoErr(err)
				is.Equal(*subAt, tc.subDate)
				_ = stream.Close()
			}
		})
	}
}

// recordAt is an event with one record that AWS stamped with arrival.
func recordAt(seq string, arrival time.Time) types.SubscribeToShardEventStream {
	ev := &types.SubscribeToShardEventStreamMemberSubscribeToShardEvent{}
	ev.Value.Records = []types.Record{{
		SequenceNumber:              aws.String(seq),
		PartitionKey:                aws.String("k"),
		Data:                        []byte("d-" + seq),
		ApproximateArrivalTimestamp: aws.Time(arrival),
	}}
	ev.Value.MillisBehindLatest = aws.Int64(0)
	return ev
}

// The reviewer's probe on #659 at db7453b. AWS's real clock is aws; the Date
// header runs a steady 6 minutes behind it. The shard was listed open
// (openAt, by the Date header) before the subscription, then a record arrived
// (arrival, by AWS's clock, later than the listing) and a caught-up event sent
// continuation number 150. Later, 1 minute after the record expired by AWS's
// clock, the continuation number is checked against the Date header.
//
// At db7453b the saved verifiedAt was the later of the arrival time and
// openAt: the arrival time, from the other clock. The 6-minute error then did
// not cancel, the check passed, and the restart resumed AFTER 150 although
// records after it may have expired. verifiedAt now holds only the Date
// header's time, the error cancels, and the shard falls back AT its record,
// which the subscription verifies.
func TestListenShard_ContinuationVerifiedAtDateFrame(t *testing.T) {
	is := is.New(t)
	const retention = 24 * time.Hour
	const dateErr = -6 * time.Minute
	aws0 := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	arrival := aws0.Add(-retention).Add(-time.Minute) // expired by now
	openAt := arrival.Add(-time.Minute).Add(dateErr)  // listing, by the Date header
	s, feed := startListenerOpen(t, newPosition(), types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, &openAt, &openAt)

	feed.ch <- recordAt("100", arrival)
	_, err := readWithin(t, s)
	is.NoErr(err)
	feed.ch <- emptyEvent("150", 0)
	drainBuffer(t, s)
	sp := s.trk.pos.Shards["s-0"]
	is.Equal(sp.Continuation, "150")
	is.Equal(*sp.VerifiedAt, openAt) // the Date header's time, not the arrival time

	now := aws0.Add(dateErr)
	kept, err := continuationKept("s-0", sp, expiry{now: &now, retention: retention})
	is.NoErr(err)
	is.True(!kept) // resume AT record 100, verified, instead of AFTER 150
}

// A drained shard passes its children the time it was listed open (openAt, by
// the Date header), never the arrival time of its last record (by AWS's
// clock). With a Date header 6 minutes behind, the arrival time would let a
// child shard whose records expired pass checkRetained.
func TestListenShard_ParentBoundDateFrame(t *testing.T) {
	is := is.New(t)
	const retention = 24 * time.Hour
	const dateErr = -6 * time.Minute
	aws0 := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	arrival := aws0.Add(-retention).Add(-time.Minute)
	openAt := arrival.Add(-time.Minute).Add(dateErr)
	s, feed := startListenerOpen(t, newPosition(), types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, &openAt, &openAt)
	s.client = fakeKinesis(t, nil)

	feed.ch <- recordAt("100", arrival)
	_, err := readWithin(t, s)
	is.NoErr(err)
	feed.ch <- childShardsEvent()
	drainBuffer(t, s)
	is.Equal(*s.parentVerifiedAt("s-0"), openAt)

	child := types.Shard{ShardId: aws.String("s-1"), ParentShardId: aws.String("s-0")}
	since := retainedSince(child, s.trk.pos, s.parentVerifiedAt)
	now := aws0.Add(dateErr)
	err = checkRetained("s-1", types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, since, expiry{now: &now, retention: retention})
	is.Equal(errCode(err), CodePositionExpired)
}
