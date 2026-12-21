// Copyright © 2024 Meroxa, Inc.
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

package source_test

import (
	"context"
	"testing"
	"time"

	kinesis "github.com/conduitio-labs/conduit-connector-kinesis"
	"github.com/conduitio-labs/conduit-connector-kinesis/source"
	testutils "github.com/conduitio-labs/conduit-connector-kinesis/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// These tests run the source behind the SDK's real source middleware and need
// the localstack from test/docker-compose.yml (see KINESIS_TEST_URL).

func newMiddlewareSource(ctx context.Context, is *is.I, streamName string) sdk.Source {
	src := source.New()
	err := sdk.Util.ParseConfig(ctx, testutils.GetTestConfig(streamName), src.Config(), kinesis.Connector.NewSpecification().SourceParams)
	is.NoErr(err)
	return src
}

// teardownWithin fails the test if Teardown does not return within d. The SDK
// gives a connector 30 s after the ctx of a blocked call is cancelled before it
// skips the connector's Teardown, so a connector's own goroutines have to stop
// well within that.
func teardownWithin(t *testing.T, src sdk.Source, d time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- src.Teardown(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("teardown failed: %v", err)
		}
	case <-time.After(d):
		t.Fatalf("teardown did not return within %s", d)
	}
}

// A listener blocked sending to a full buffer must not stop Teardown.
func TestSource_TeardownWithFullBuffer(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)
	testutils.PutRecords(ctx, is, client, streamName, 0, 150)

	src := newMiddlewareSource(ctx, is, streamName)
	is.NoErr(src.Open(ctx, nil))

	// Nobody reads, so the listener fills the 100 record buffer and then
	// blocks on the next send.
	time.Sleep(8 * time.Second)

	teardownWithin(t, src, 20*time.Second)
	is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
}

// Teardown while a Read is blocked on an empty stream, through the SDK
// middleware.
func TestSource_TeardownWhileReadBlocked(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	src := newMiddlewareSource(ctx, is, streamName)
	is.NoErr(src.Open(ctx, nil))

	// like the engine, cancel the ctx of the blocked Read, then tear down
	readCtx, cancelRead := context.WithCancel(ctx)
	defer cancelRead()
	readDone := make(chan error, 1)
	go func() {
		_, err := src.Read(readCtx)
		readDone <- err
	}()
	time.Sleep(time.Second)
	cancelRead()

	teardownWithin(t, src, 20*time.Second)
	select {
	case <-readDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Read did not return after Teardown")
	}
	is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
}
