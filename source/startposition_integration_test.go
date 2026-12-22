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
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	testutils "github.com/conduitio-labs/conduit-connector-kinesis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

func readPayload(ctx context.Context, is *is.I, src *Source) (payload string, pos []byte) {
	is.Helper()
	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rec, err := src.Read(readCtx)
	is.NoErr(err)
	return string(rec.Payload.After.Bytes()), rec.Position
}

// firstRunAtTip is the first run of TestSource_StartFromLatestLifecycle: a
// record written before the pipeline exists is not read, the ones written
// after are. It returns the position of the first record read, and false when
// localstack served the record from before the subscription (see the test).
func firstRunAtTip(ctx context.Context, is *is.I, client *kinesis.Client, streamName string) (opencdc.Position, bool) {
	is.Helper()
	// written before the pipeline exists: LATEST does not read it
	testutils.PutRecords(ctx, is, client, streamName, 0, 1)
	time.Sleep(3 * time.Second)

	first := newTestSource(streamName)
	defer teardownQuietly(ctx, first)
	first.config.StartFromLatest = true
	starts := newClampingTransport()
	first.httpClient = &http.Client{Transport: starts}
	is.NoErr(first.LifecycleOnCreated(ctx, nil))
	is.NoErr(first.Open(ctx, nil))
	is.Equal(starts.startsOf("shardId-000000000000"), []string{"LATEST"}) // first run starts at the tip

	testutils.PutRecords(ctx, is, client, streamName, 1, 3)
	got, pos := readPayload(ctx, is, first)
	if got == "rec-0000" {
		renewals := starts.startsOf("shardId-000000000000")
		if len(renewals) == 1 {
			return nil, false
		}
		// localstack ended the LATEST subscription before rec-0001
		// arrived, and the renewal started at the start anchor, 5 minutes
		// before the first start (anchorMargin): rec-0000 is read again,
		// which is at-least-once, never a skip.
		is.Equal(renewals[1], "AT_TIMESTAMP")
		got, pos = readPayload(ctx, is, first)
	}
	is.Equal(got, "rec-0001")
	got, _ = readPayload(ctx, is, first)
	is.Equal(got, "rec-0002")
	is.NoErr(first.Teardown(ctx))
	return pos, true
}

// startFromLatest follows Conduit's lifecycle: LifecycleOnCreated runs on the
// first start only, and Conduit stores a position only when it acks a record.
//
//   - first run: starts at the tip, records already in the stream are not read;
//   - restart before the first ack: nothing is stored, so starting at the tip
//     again would skip records; the source refuses with a coded error;
//   - restart after an ack: resumes from the position.
func TestSource_StartFromLatestLifecycle(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	client := testutils.NewTestClient(ctx, is)

	// localstack 3.4 sometimes serves a LATEST subscription from a record
	// written before it, and then serves that record again and again
	// (kinesis-mock's iterator does not advance). The source asked for
	// LATEST, which firstRunAtTip checks; that run says nothing about the
	// source, so it is repeated on a new stream.
	var streamName string
	var pos opencdc.Position
	for attempt := 1; ; attempt++ {
		var cleanup func()
		var atTip bool
		streamName, cleanup = testutils.SetupTestStream(ctx, is)
		defer cleanup()
		pos, atTip = firstRunAtTip(ctx, is, client, streamName)
		if atTip {
			break
		}
		t.Logf("attempt %d: localstack served a record from before the LATEST subscription", attempt)
		is.True(attempt < 3)
	}

	// Conduit restarts the pipeline before anything was acked: its position
	// is still nil, and LifecycleOnCreated is not called again.
	restarted := newTestSource(streamName)
	defer teardownQuietly(ctx, restarted)
	restarted.config.StartFromLatest = true
	err := restarted.Open(ctx, nil)
	is.Equal(errCode(err), CodeStartPositionLost)
	is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0) // refused before anything was created
	is.NoErr(restarted.Teardown(ctx))

	// startFromLatest=false is the way out the error offers
	snapshot := newTestSource(streamName)
	defer teardownQuietly(ctx, snapshot)
	is.NoErr(snapshot.Open(ctx, nil))
	got, _ := readPayload(ctx, is, snapshot)
	is.Equal(got, "rec-0000")
	is.NoErr(snapshot.Teardown(ctx))

	// After an ack Conduit has a position: restart resumes from it, also
	// across records written while the pipeline was down.
	testutils.PutRecords(ctx, is, client, streamName, 3, 4)
	resumed := newTestSource(streamName)
	defer teardownQuietly(ctx, resumed)
	resumed.config.StartFromLatest = true
	is.NoErr(resumed.Open(ctx, pos))
	got, _ = readPayload(ctx, is, resumed)
	is.Equal(got, "rec-0002") // after rec-0001, the acked record
	got, _ = readPayload(ctx, is, resumed)
	is.Equal(got, "rec-0003")
	is.NoErr(resumed.Teardown(ctx))
}
