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

package source

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	testutils "github.com/conduitio-labs/conduit-connector-kinesis/test"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// These tests need the localstack from test/docker-compose.yml (see
// KINESIS_TEST_URL in test/utils.go).

func newTestSource(streamName string) *Source {
	src := newSource()
	src.config.AWSRegion = "us-east-1"
	src.config.AWSAccessKeyID = "accesskeymock"
	src.config.AWSSecretAccessKey = "accesssecretmock"
	src.config.AWSURL = testutils.LocalstackURL()
	src.config.StreamName = streamName
	return src
}

// teardownQuietly tears a source down at the end of a test, also when an
// assertion failed before the test did so itself; otherwise goleak reports the
// subscriptions the source left open, and that report buries the failure.
// Teardown can be called again: a source the test tore down has nothing left.
func teardownQuietly(ctx context.Context, src *Source) {
	_ = src.Teardown(ctx)
}

func TestSource_TeardownWithoutOpen(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	src := newTestSource("unused")
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// If Open fails after the consumer was registered, Teardown still has to
// deregister it, otherwise it stays in AWS (and counts against the stream's
// limit of 20 consumers).
func TestSource_TeardownAfterFailedOpenDeregistersConsumer(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	openCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	raw := newTestSource(streamName)
	defer teardownQuietly(ctx, raw)
	base := &http.Transport{}
	// cancel the Open ctx when Open starts waiting for the consumer
	raw.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.Header.Get("X-Amz-Target"), "DescribeStreamConsumer") {
			cancel()
		}
		return base.RoundTrip(r)
	})}

	err := raw.Open(openCtx, nil)
	is.True(err != nil)
	is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 1)

	is.NoErr(raw.Teardown(ctx))
	base.CloseIdleConnections()
	is.Equal(testutils.ConsumerCount(ctx, is, client, streamName), 0)
}

// Renewing the subscriptions must not skip records written in between.
//
// The test waits until every record was read, not for a fixed time: on
// localstack a record can take long to be served (its subscriptions poll
// GetRecords), and a slow record is not a lost one. What would be a loss is
// the source starting a subscription past a record it had not delivered; the
// transport records every subscription's starting point, and the test checks
// that none passed a record that was still missing. The cap only bounds a run
// that localstack stalls.
func TestSource_ResubscribeKeepsAllRecords(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	is := is.New(t)
	ctx := context.Background()

	streamName, cleanup := testutils.SetupTestStream(ctx, is)
	defer cleanup()
	client := testutils.NewTestClient(ctx, is)

	ct := newClampingTransport()
	raw := newTestSource(streamName)
	defer teardownQuietly(ctx, raw)
	raw.httpClient = &http.Client{Transport: ct}
	raw.config.StartFromLatest = true
	raw.resubscribeInterval = time.Second
	is.NoErr(raw.LifecycleOnCreated(ctx, nil))
	is.NoErr(raw.Open(ctx, nil))
	defer func() { is.NoErr(raw.Teardown(ctx)) }()

	const total = 40
	type written struct{ shard, seq string }
	var mu sync.Mutex
	seqs := map[string]written{}
	go func() {
		for i := 0; i < total; i++ {
			key := fmt.Sprintf("rec-%04d", i)
			out, err := client.PutRecord(ctx, &kinesis.PutRecordInput{
				StreamName:   aws.String(streamName),
				PartitionKey: aws.String("pk"),
				Data:         []byte(key),
			})
			if err == nil {
				mu.Lock()
				seqs[key] = written{shard: aws.ToString(out.ShardId), seq: aws.ToString(out.SequenceNumber)}
				mu.Unlock()
			}
			time.Sleep(150 * time.Millisecond)
		}
	}()

	seen := map[string]int{}
	readCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	for len(seen) < total {
		rec, err := raw.Read(readCtx)
		if err != nil {
			t.Logf("read stopped: %v", err)
			break
		}
		seen[string(rec.Payload.After.Bytes())]++
	}
	mu.Lock()
	defer mu.Unlock()
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("rec-%04d", i)
		switch w, ok := seqs[key]; {
		case seen[key] == 1:
		case seen[key] > 1:
			t.Errorf("record %s delivered %d times, want 1", key, seen[key])
		case !ok:
			t.Errorf("record %s was not written", key)
		default:
			if past := ct.startsPast(w.shard, w.seq); len(past) > 0 {
				t.Errorf("record %s (%s %s) skipped: subscriptions started past it: %v", key, w.shard, w.seq, past)
			} else {
				t.Errorf("record %s (%s %s) not served by Kinesis within 3 minutes; no subscription started past it (not skipped)", key, w.shard, w.seq)
			}
		}
	}
}
