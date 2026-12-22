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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/smithy-go/eventstream"
	testutils "github.com/conduitio-labs/conduit-connector-kinesis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// clampingTransport makes localstack behave like a Kinesis that, instead of
// rejecting a subscription at a sequence number it no longer has, serves it
// from the oldest record it still has. Whether real Kinesis does that is not
// known (only localstack was observed), so the source must not depend on
// either answer.
//
// A SubscribeToShard request that starts at (AT or AFTER) a sequence number in
// clamp is rewritten to start AFTER the mapped sequence number: the records in
// between "expired". hold makes new subscriptions wait until release, and cut
// ends the subscriptions that are open, so a test can force a renewal.
//
// It also makes localstack's events look like AWS's where they differ. On an
// idle shard localstack's continuation number is the subscription's starting
// point ("0" for TRIM_HORIZON and LATEST), not the shard's last record, so the
// source never resumes from it there. setCont makes the events without records
// of a shard carry the given continuation number and MillisBehindLatest 0.
// shiftDate moves the Date header of ListShards responses, the clock the
// source checks the retention period with.
type clampingTransport struct {
	base *http.Transport

	mu     sync.Mutex
	clamp  map[string]string
	held   chan struct{}
	bodies []io.Closer
	// cont is the continuation number per shard; contSeen counts the events
	// that carried it.
	cont     map[string]string
	contSeen map[string]int
	// starts is the starting position of every SubscribeToShard request per
	// shard, as the source sent it.
	starts    map[string][]string
	startSeqs map[string][]startAt
	dateShift time.Duration
}

func newClampingTransport() *clampingTransport {
	return &clampingTransport{
		base:      &http.Transport{},
		clamp:     map[string]string{},
		cont:      map[string]string{},
		contSeen:  map[string]int{},
		starts:    map[string][]string{},
		startSeqs: map[string][]startAt{},
	}
}

// startAt is the starting position of one SubscribeToShard request.
type startAt struct {
	typ, seq string
}

// startsPast returns the subscriptions of shard that started past the record
// seq: AT a later sequence number, or AFTER it or a later one. A source that
// started such a subscription before it delivered seq skipped it.
func (c *clampingTransport) startsPast(shard, seq string) []startAt {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, _ := new(big.Int).SetString(seq, 10)
	var past []startAt
	for _, st := range c.startSeqs[shard] {
		n, ok := new(big.Int).SetString(st.seq, 10)
		if !ok {
			continue
		}
		switch st.typ {
		case "AT_SEQUENCE_NUMBER":
			if n.Cmp(m) > 0 {
				past = append(past, st)
			}
		case "AFTER_SEQUENCE_NUMBER":
			if n.Cmp(m) >= 0 {
				past = append(past, st)
			}
		}
	}
	return past
}

// CloseIdleConnections lets http.Client.CloseIdleConnections, which Teardown
// calls, reach the transport underneath.
func (c *clampingTransport) CloseIdleConnections() {
	c.base.CloseIdleConnections()
}

func (c *clampingTransport) setCont(shard, seq string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cont[shard] = seq
	c.contSeen[shard] = 0
}

// waitCont waits until n events of shard carried the continuation number set
// last. The SDK hands events on through unbuffered channels, so once event n
// was decoded, the listener has handled event n-2.
func (c *clampingTransport) waitCont(t *testing.T, shard string, n int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		seen := c.contSeen[shard]
		c.mu.Unlock()
		if seen >= n {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("shard %s: no %d events with the continuation number", shard, n)
}

// startsOf returns the starting position type of every SubscribeToShard
// request of shard so far, in order.
func (c *clampingTransport) startsOf(shard string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.starts[shard]...)
}

func (c *clampingTransport) lastStart(shard string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.starts[shard]
	if len(s) == 0 {
		return ""
	}
	return s[len(s)-1]
}

func (c *clampingTransport) shiftDate(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dateShift = d
}

func (c *clampingTransport) setClamp(from, to string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clamp[from] = to
}

func (c *clampingTransport) hold() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = make(chan struct{})
}

func (c *clampingTransport) release() {
	c.mu.Lock()
	defer c.mu.Unlock()
	close(c.held)
	c.held = nil
}

func (c *clampingTransport) cut() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.bodies {
		_ = b.Close()
	}
	c.bodies = nil
}

func (c *clampingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	target := r.Header.Get("X-Amz-Target")
	if strings.HasSuffix(target, ".ListShards") {
		return c.listShards(r)
	}
	if !strings.HasSuffix(target, ".SubscribeToShard") {
		return c.forward(r)
	}
	c.mu.Lock()
	held := c.held
	c.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-r.Context().Done():
			return nil, fmt.Errorf("held subscription: %w", r.Context().Err())
		}
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, fmt.Errorf("read request: %w", err)
	}
	var in map[string]any
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, fmt.Errorf("decode request: %w", err)
	}
	shard, _ := in["ShardId"].(string)
	if sp, ok := in["StartingPosition"].(map[string]any); ok {
		typ, _ := sp["Type"].(string)
		seq, _ := sp["SequenceNumber"].(string)
		c.mu.Lock()
		c.starts[shard] = append(c.starts[shard], typ)
		c.startSeqs[shard] = append(c.startSeqs[shard], startAt{typ: typ, seq: seq})
		c.mu.Unlock()
		if seq, ok := sp["SequenceNumber"].(string); ok {
			c.mu.Lock()
			to, clamped := c.clamp[seq]
			c.mu.Unlock()
			if clamped {
				in["StartingPosition"] = map[string]any{"Type": "AFTER_SEQUENCE_NUMBER", "SequenceNumber": to}
			}
		}
	}
	if body, err = json.Marshal(in); err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.Header.Set("Content-Length", fmt.Sprint(len(body)))

	resp, err := c.forward(r)
	if err == nil && resp.StatusCode == http.StatusOK {
		resp.Body = &eventRewriter{up: resp.Body, br: bufio.NewReader(resp.Body), shard: shard, ct: c}
	}
	if err == nil {
		c.mu.Lock()
		c.bodies = append(c.bodies, resp.Body)
		c.mu.Unlock()
	}
	return resp, err
}

func (c *clampingTransport) listShards(r *http.Request) (*http.Response, error) {
	resp, err := c.forward(r)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	shift := c.dateShift
	c.mu.Unlock()
	if shift != 0 {
		if t, perr := http.ParseTime(resp.Header.Get("Date")); perr == nil {
			resp.Header.Set("Date", t.Add(shift).UTC().Format(http.TimeFormat))
		}
	}
	return resp, nil
}

// rewriteEvent gives an event without records of shard the continuation
// number set for it, as AWS would send on an idle shard.
func (c *clampingTransport) rewriteEvent(shard string, payload []byte) []byte {
	c.mu.Lock()
	cont := c.cont[shard]
	c.mu.Unlock()
	if cont == "" {
		return payload
	}
	var ev map[string]any
	if err := json.Unmarshal(payload, &ev); err != nil {
		return payload
	}
	if _, isEvent := ev["ContinuationSequenceNumber"]; !isEvent {
		return payload
	}
	if recs, _ := ev["Records"].([]any); len(recs) > 0 {
		return payload
	}
	ev["ContinuationSequenceNumber"] = cont
	ev["MillisBehindLatest"] = 0
	out, err := json.Marshal(ev)
	if err != nil {
		return payload
	}
	c.mu.Lock()
	c.contSeen[shard]++
	c.mu.Unlock()
	return out
}

// eventRewriter decodes the event stream of a subscription, passes every
// message through rewriteEvent and encodes it again. It reads one message per
// Read that finds its buffer empty and starts no goroutine.
type eventRewriter struct {
	up    io.ReadCloser
	br    *bufio.Reader
	shard string
	ct    *clampingTransport

	buf []byte
	err error
}

func (e *eventRewriter) Read(p []byte) (int, error) {
	for len(e.buf) == 0 {
		if e.err != nil {
			return 0, e.err
		}
		// io.EOF between two messages is the end of the stream.
		if _, err := e.br.Peek(1); err != nil {
			e.err = err
			continue
		}
		msg, err := eventstream.NewDecoder().Decode(e.br, nil)
		if err != nil {
			e.err = err
			continue
		}
		msg.Payload = e.ct.rewriteEvent(e.shard, msg.Payload)
		var out bytes.Buffer
		if err := eventstream.NewEncoder().Encode(&out, msg); err != nil {
			e.err = err
			continue
		}
		e.buf = out.Bytes()
	}
	n := copy(p, e.buf)
	e.buf = e.buf[n:]
	return n, nil
}

func (e *eventRewriter) Close() error {
	if err := e.up.Close(); err != nil {
		return fmt.Errorf("close subscription body: %w", err)
	}
	return nil
}

func (c *clampingTransport) forward(r *http.Request) (*http.Response, error) {
	resp, err := c.base.RoundTrip(r)
	if err != nil {
		return nil, fmt.Errorf("localstack: %w", err)
	}
	return resp, nil
}

func putRecord(ctx context.Context, is *is.I, client *kinesis.Client, streamName, data string) string {
	is.Helper()
	out, err := client.PutRecord(ctx, &kinesis.PutRecordInput{
		StreamName:   aws.String(streamName),
		PartitionKey: aws.String("pk"),
		Data:         []byte(data),
	})
	is.NoErr(err)
	return *out.SequenceNumber
}

// A resume from a saved sequence number whose records have expired, on a
// Kinesis that serves the subscription from the oldest record it still has
// instead of rejecting it. Connector 0.3.0 resumed AFTER the saved number and
// read on from rec-0004: rec-0002 and rec-0003 were lost and nothing reported
// it. The source must fail with kinesis.position_expired instead.
func TestSource_ResumeDetectsClampedSequenceNumber(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	var seqs []string
	for i := 0; i < 6; i++ {
		seqs = append(seqs, putRecord(ctx, is, client, streamName, fmt.Sprintf("rec-%04d", i)))
	}
	// serverHorizonAt: the pipeline "first started" at the oldest record just
	// now, so the other shard, which has no progress, has a Date-header time
	// to be checked against (a position without one fails closed).
	horizon := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	pos := opencdc.Position(fmt.Sprintf(`{"version":1,"serverHorizonAt":%q,"shards":{"shardId-000000000000":{"sequenceNumber":%q}}}`, horizon, seqs[1]))

	// Control: while the saved record is there, the resume reads on right after it.
	ok := newTestSource(streamName)
	defer teardownQuietly(ctx, ok)
	is.NoErr(ok.Open(ctx, pos))
	got, _ := readPayload(ctx, is, ok)
	is.Equal(got, "rec-0002")
	is.NoErr(ok.Teardown(ctx))

	// rec-0001 to rec-0003 "expired": Kinesis starts after rec-0003.
	ct := newClampingTransport()
	ct.setClamp(seqs[1], seqs[3])
	src := newTestSource(streamName)
	defer teardownQuietly(ctx, src)
	src.httpClient = &http.Client{Transport: ct}
	is.NoErr(src.Open(ctx, pos))

	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rec, err := src.Read(readCtx)
	if err == nil {
		t.Fatalf("read %q after a clamped resume; rec-0002 and rec-0003 were skipped", rec.Payload.After.Bytes())
	}
	is.Equal(errCode(err), CodePositionExpired)
	// Teardown reports the failed listener again.
	if err := src.Teardown(ctx); err != nil {
		is.Equal(errCode(err), CodePositionExpired)
	}
}

// The same gap on a renewal while the pipeline runs (a source far enough behind
// for its last record to expire before the subscription is renewed). The
// renewal starts AT the last record handed to the buffer and must get that
// record back first.
func TestSource_RenewalDetectsClampedSequenceNumber(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	ct := newClampingTransport()
	src := newTestSource(streamName)
	defer teardownQuietly(ctx, src)
	src.httpClient = &http.Client{Transport: ct}
	is.NoErr(src.Open(ctx, nil))

	var seqs []string
	for i := 0; i < 3; i++ {
		seqs = append(seqs, putRecord(ctx, is, client, streamName, fmt.Sprintf("rec-%04d", i)))
	}
	for i := 0; i < 3; i++ {
		got, _ := readPayload(ctx, is, src)
		is.Equal(got, fmt.Sprintf("rec-%04d", i))
	}

	// End the subscription and hold its renewal until the stream has moved on.
	ct.hold()
	ct.cut()
	for i := 3; i < 7; i++ {
		seqs = append(seqs, putRecord(ctx, is, client, streamName, fmt.Sprintf("rec-%04d", i)))
	}
	// rec-0002 to rec-0004 "expired" while the source was behind.
	ct.setClamp(seqs[2], seqs[4])
	ct.release()

	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rec, err := src.Read(readCtx)
	if err == nil {
		t.Fatalf("read %q after a clamped renewal; rec-0003 and rec-0004 were skipped", rec.Payload.After.Bytes())
	}
	is.Equal(errCode(err), CodePositionExpired)
	// Teardown reports the failed listener again.
	if err := src.Teardown(ctx); err != nil {
		is.Equal(errCode(err), CodePositionExpired)
	}
}

// A pipeline that first started from LATEST on a host whose clock runs ahead of
// AWS, within anchorMargin. A shard with no acknowledged record resumes at the
// time the pipeline started, minus the margin, and reads the record written to
// that shard after the start. Connector 0.3.0 took that time from the host
// clock alone; a clock further ahead now stops the source
// (TestSource_ClockSkewFailsClosed).
func TestSource_StartFromLatestSkewedHostClock(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 2)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)
	keys := testutils.OpenShardHashKeys(ctx, is, client, streamName)
	is.Equal(len(keys), 2)
	skewed := func() time.Time { return time.Now().Add(4 * time.Minute) }

	first := newTestSource(streamName)
	defer teardownQuietly(ctx, first)
	first.config.StartFromLatest = true
	first.now = skewed
	is.NoErr(first.LifecycleOnCreated(ctx, nil))
	is.NoErr(first.Open(ctx, nil))

	testutils.PutRecordToHashKey(ctx, is, client, streamName, keys["shardId-000000000000"], "a-0")
	got, pos := readPayload(ctx, is, first)
	is.Equal(got, "a-0")
	// Written after the start, never acknowledged: shard 1 has no entry in pos.
	testutils.PutRecordToHashKey(ctx, is, client, streamName, keys["shardId-000000000001"], "b-0")
	is.NoErr(first.Teardown(ctx))
	is.True(!strings.Contains(string(pos), "shardId-000000000001"))

	resumed := newTestSource(streamName)
	defer teardownQuietly(ctx, resumed)
	resumed.config.StartFromLatest = true
	resumed.now = skewed
	is.NoErr(resumed.Open(ctx, pos))
	got, _ = readPayload(ctx, is, resumed)
	is.Equal(got, "b-0")
	is.NoErr(resumed.Teardown(ctx))
}

// The host clock and the Date header of the Kinesis responses differ by more
// than anchorMargin. On a first start from LATEST the anchor would be late if
// the clock that is right were the one ahead, and a wrong Date header would
// also move the retention checks; which clock is wrong cannot be known, so
// Open stops with kinesis.clock_skew before it registers a consumer. Within
// the margin the same start goes ahead.
func TestSource_ClockSkewFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hostShift time.Duration
		dateShift time.Duration
		want      string
	}{
		{name: "host ahead", hostShift: 10 * time.Minute, want: CodeClockSkew},
		{name: "Date ahead", dateShift: 10 * time.Minute, want: CodeClockSkew},
		{name: "within margin", dateShift: 4 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
			is := is.New(t)
			ctx := context.Background()

			streamName, cleanup := testutils.SetupTestStream(ctx, is)
			defer cleanup()
			client := testutils.NewTestClient(ctx, is)

			ct := newClampingTransport()
			ct.shiftDate(tc.dateShift)
			src := newTestSource(streamName)
			defer teardownQuietly(ctx, src)
			src.config.StartFromLatest = true
			src.httpClient = &http.Client{Transport: ct}
			src.now = func() time.Time { return time.Now().Add(tc.hostShift) }
			is.NoErr(src.LifecycleOnCreated(ctx, nil))
			err := src.Open(ctx, nil)
			if tc.want == "" {
				is.NoErr(err)
				is.NoErr(src.Teardown(ctx))
				return
			}
			is.Equal(errCode(err), tc.want)
			is.NoErr(src.Teardown(ctx))
			is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
		})
	}
}

// An idle shard whose last record has aged out of the stream while the
// pipeline runs. Kinesis keeps sending events without records whose
// continuation number covers the shard, and the renewal resumes after it: there
// is nothing to verify and the pipeline keeps running. Renewing AT the last
// record instead fails with kinesis.position_expired once that record is gone,
// although nothing was lost.
func TestSource_IdleRenewalFromContinuation(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()
	const shard = "shardId-000000000000"

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	ct := newClampingTransport()
	src := newTestSource(streamName)
	defer teardownQuietly(ctx, src)
	src.httpClient = &http.Client{Transport: ct}
	is.NoErr(src.Open(ctx, nil))
	defer func() { is.NoErr(src.Teardown(ctx)) }()

	var seqs []string
	for i := 0; i < 3; i++ {
		seqs = append(seqs, putRecord(ctx, is, client, streamName, fmt.Sprintf("rec-%04d", i)))
	}
	for i := 0; i < 3; i++ {
		got, _ := readPayload(ctx, is, src)
		is.Equal(got, fmt.Sprintf("rec-%04d", i))
	}

	// The shard is idle; AWS's events carry its last record as the
	// continuation number.
	ct.setCont(shard, seqs[2])
	ct.waitCont(t, shard, 4)

	// rec-0002 aged out: a subscription at it starts after it.
	ct.setClamp(seqs[2], seqs[2])
	ct.cut()
	putRecord(ctx, is, client, streamName, "rec-0003")

	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rec, err := src.Read(readCtx)
	is.NoErr(err)
	is.Equal(string(rec.Payload.After.Bytes()), "rec-0003")
	is.Equal(ct.lastStart(shard), "AFTER_SEQUENCE_NUMBER")
}

// The same idle shard across a restart. The continuation number reaches the
// saved position with the next record of another shard, and the restart
// resumes after it, although the shard's last record has aged out. Without it
// the restart resumes AT that record and stops with kinesis.position_expired.
func TestSource_RestartAfterIdleShard(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()
	const idle, busy = "shardId-000000000000", "shardId-000000000001"

	streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 2)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)
	keys := testutils.OpenShardHashKeys(ctx, is, client, streamName)

	ct := newClampingTransport()
	first := newTestSource(streamName)
	defer teardownQuietly(ctx, first)
	first.httpClient = &http.Client{Transport: ct}
	is.NoErr(first.LifecycleOnCreated(ctx, nil))
	is.NoErr(first.Open(ctx, nil))

	testutils.PutRecordToHashKey(ctx, is, client, streamName, keys[idle], "a-0")
	got, pos := readPayload(ctx, is, first)
	is.Equal(got, "a-0")
	d, err := decodePosition(pos)
	is.NoErr(err)
	lastA := d.pos.Shards[idle].SequenceNumber

	ct.setCont(idle, lastA)
	ct.waitCont(t, idle, 4)
	testutils.PutRecordToHashKey(ctx, is, client, streamName, keys[busy], "b-0")
	got, pos = readPayload(ctx, is, first)
	is.Equal(got, "b-0")
	is.NoErr(first.Teardown(ctx))

	d, err = decodePosition(pos)
	is.NoErr(err)
	is.Equal(d.pos.Shards[idle].Continuation, lastA)
	is.True(d.pos.Shards[idle].VerifiedAt != nil)

	// a-0 aged out while the pipeline was stopped.
	ct2 := newClampingTransport()
	ct2.setClamp(lastA, lastA)
	resumed := newTestSource(streamName)
	defer teardownQuietly(ctx, resumed)
	resumed.httpClient = &http.Client{Transport: ct2}
	is.NoErr(resumed.Open(ctx, pos))
	defer func() { is.NoErr(resumed.Teardown(ctx)) }()
	is.Equal(ct2.lastStart(idle), "AFTER_SEQUENCE_NUMBER")

	testutils.PutRecordToHashKey(ctx, is, client, streamName, keys[idle], "a-1")
	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rec, err := resumed.Read(readCtx)
	is.NoErr(err)
	is.Equal(string(rec.Payload.After.Bytes()), "a-1")
}

// A shard without progress in the saved position resumes at the time the
// pipeline first started (startFromLatest) or at the oldest record. When the
// pipeline was stopped for longer than the stream's retention period, records
// of that shard may have expired before they were read: the restart stops
// with kinesis.position_expired before it creates anything in AWS. AWS's
// clock is moved 25 hours ahead (retention 24 hours) through the Date header.
func TestSource_RestartPastRetentionFailsClosed(t *testing.T) {
	for _, latest := range []bool{true, false} {
		t.Run(fmt.Sprintf("startFromLatest=%v", latest), func(t *testing.T) {
			defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
			is := is.New(t)
			ctx := context.Background()

			streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 2)
			defer cleanup()
			client := testutils.NewTestClient(ctx, is)
			keys := testutils.OpenShardHashKeys(ctx, is, client, streamName)

			first := newTestSource(streamName)
			defer teardownQuietly(ctx, first)
			first.config.StartFromLatest = latest
			is.NoErr(first.LifecycleOnCreated(ctx, nil))
			is.NoErr(first.Open(ctx, nil))
			testutils.PutRecordToHashKey(ctx, is, client, streamName, keys["shardId-000000000000"], "a-0")
			_, pos := readPayload(ctx, is, first)
			is.NoErr(first.Teardown(ctx))
			// shard 1 has no progress
			is.True(!strings.Contains(string(pos), "shardId-000000000001"))

			// Control: within the retention period the restart goes ahead.
			ok := newTestSource(streamName)
			defer teardownQuietly(ctx, ok)
			ok.config.StartFromLatest = latest
			is.NoErr(ok.Open(ctx, pos))
			is.NoErr(ok.Teardown(ctx))

			ct := newClampingTransport()
			ct.shiftDate(25 * time.Hour)
			late := newTestSource(streamName)
			defer teardownQuietly(ctx, late)
			late.config.StartFromLatest = latest
			late.httpClient = &http.Client{Transport: ct}
			// Both clocks 25 h on, so the clock-skew check passes and the
			// retention check is what stops the start.
			late.now = func() time.Time { return time.Now().Add(25 * time.Hour) }
			err := late.Open(ctx, pos)
			is.Equal(errCode(err), CodePositionExpired)
			is.True(strings.Contains(err.Error(), "shardId-000000000001"))
			is.NoErr(late.Teardown(ctx))
			is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
		})
	}
}
