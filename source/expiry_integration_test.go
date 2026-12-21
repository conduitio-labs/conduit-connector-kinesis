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
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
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
type clampingTransport struct {
	base http.RoundTripper

	mu     sync.Mutex
	clamp  map[string]string
	held   chan struct{}
	bodies []io.Closer
}

func newClampingTransport() *clampingTransport {
	return &clampingTransport{base: &http.Transport{}, clamp: map[string]string{}}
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
	if !strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".SubscribeToShard") {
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
	if sp, ok := in["StartingPosition"].(map[string]any); ok {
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
	if err == nil {
		c.mu.Lock()
		c.bodies = append(c.bodies, resp.Body)
		c.mu.Unlock()
	}
	return resp, err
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
	pos := opencdc.Position(fmt.Sprintf(`{"version":1,"shards":{"shardId-000000000000":{"sequenceNumber":%q}}}`, seqs[1]))

	// Control: while the saved record is there, the resume reads on right after it.
	ok := newTestSource(streamName)
	is.NoErr(ok.Open(ctx, pos))
	got, _ := readPayload(ctx, is, ok)
	is.Equal(got, "rec-0002")
	is.NoErr(ok.Teardown(ctx))

	// rec-0001 to rec-0003 "expired": Kinesis starts after rec-0003.
	ct := newClampingTransport()
	ct.setClamp(seqs[1], seqs[3])
	src := newTestSource(streamName)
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
// AWS. A shard with no acknowledged record resumes at the time the pipeline
// started. Connector 0.3.0 took that time from the host clock, ten minutes
// late here, and skipped the record written to that shard after the start.
func TestSource_StartFromLatestSkewedHostClock(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStreamWithShards(ctx, is, 2)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)
	keys := testutils.OpenShardHashKeys(ctx, is, client, streamName)
	is.Equal(len(keys), 2)
	skewed := func() time.Time { return time.Now().Add(10 * time.Minute) }

	first := newTestSource(streamName)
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
	resumed.config.StartFromLatest = true
	resumed.now = skewed
	is.NoErr(resumed.Open(ctx, pos))
	got, _ = readPayload(ctx, is, resumed)
	is.Equal(got, "b-0")
	is.NoErr(resumed.Teardown(ctx))
}
