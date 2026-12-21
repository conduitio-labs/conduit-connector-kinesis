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
	"testing"
	"time"

	testutils "github.com/conduitio-labs/conduit-connector-kinesis/test"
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

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	// written before the pipeline exists: LATEST does not read it
	testutils.PutRecords(ctx, is, client, streamName, 0, 1)
	time.Sleep(3 * time.Second)

	first := newTestSource(streamName)
	defer teardownQuietly(ctx, first)
	first.config.StartFromLatest = true
	is.NoErr(first.LifecycleOnCreated(ctx, nil))
	is.NoErr(first.Open(ctx, nil))

	testutils.PutRecords(ctx, is, client, streamName, 1, 3)
	got, pos := readPayload(ctx, is, first)
	is.Equal(got, "rec-0001") // first run starts at the tip
	got, _ = readPayload(ctx, is, first)
	is.Equal(got, "rec-0002")
	is.NoErr(first.Teardown(ctx))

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
	got, _ = readPayload(ctx, is, snapshot)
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
