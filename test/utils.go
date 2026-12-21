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

package testutils

import (
	"context"
	"fmt"
	"net/http"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/cenkalti/backoff/v4"
	"github.com/conduitio-labs/conduit-connector-kinesis/common"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/matryer/is"
)

func GetRecords(ctx context.Context, is *is.I, streamName string) []types.Record {
	client := NewTestClient(ctx, is)

	streamData, err := client.DescribeStream(ctx, &kinesis.DescribeStreamInput{
		StreamName: &streamName,
	})
	is.NoErr(err)

	listShards, err := client.ListShards(ctx, &kinesis.ListShardsInput{
		StreamARN: streamData.StreamDescription.StreamARN,
	})
	is.NoErr(err)

	var recs []types.Record
	for _, shard := range listShards.Shards {
		si, err := client.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
			ShardId:           shard.ShardId,
			ShardIteratorType: types.ShardIteratorTypeTrimHorizon,
			StreamARN:         streamData.StreamDescription.StreamARN,
		})
		is.NoErr(err)

		getRecs, err := client.GetRecords(ctx, &kinesis.GetRecordsInput{
			StreamARN:     streamData.StreamDescription.StreamARN,
			ShardIterator: si.ShardIterator,
		})
		is.NoErr(err)

		recs = append(recs, getRecs.Records...)
	}

	return recs
}

func NewTestClient(ctx context.Context, is *is.I) *kinesis.Client {
	client, err := common.NewClient(ctx, &http.Client{}, common.Config{
		AWSRegion:          "us-east-1",
		AWSAccessKeyID:     "accesskeymock",
		AWSSecretAccessKey: "accesssecretmock",
		AWSURL:             LocalstackURL(),
	})
	is.NoErr(err)

	return client
}

func RandomStreamName(prefix string) string {
	return prefix + uuid.NewString()[:8]
}

// SetupTestStream creates a test stream and returns the name of the stream and a function to delete the stream.
func SetupTestStream(ctx context.Context, is *is.I) (streamName string, cleanup func()) {
	client := NewTestClient(ctx, is)

	streamName = RandomStreamName("stream_")
	_, err := client.CreateStream(ctx, &kinesis.CreateStreamInput{
		StreamName: &streamName,
	})
	is.NoErr(err)

	err = backoff.Retry(func() error {
		streamStatus, err := client.DescribeStream(ctx, &kinesis.DescribeStreamInput{
			StreamName: &streamName,
		})
		if err != nil {
			return fmt.Errorf("failed to describe stream: %w", err)
		} else if streamStatus.StreamDescription.StreamStatus == types.StreamStatusActive {
			return nil
		}
		return fmt.Errorf("stream %s is not active", streamName)
	}, backoff.NewExponentialBackOff())
	if err != nil {
		is.Fail() // stream not ready
	}

	return streamName, func() {
		_, err := client.DeleteStream(ctx, &kinesis.DeleteStreamInput{
			EnforceConsumerDeletion: aws.Bool(true),
			StreamName:              &streamName,
		})
		is.NoErr(err)
	}
}

// SetupTestStreamWithShards creates a stream with n shards and returns its name
// and a function to delete it.
func SetupTestStreamWithShards(ctx context.Context, is *is.I, n int32) (streamName string, cleanup func()) {
	client := NewTestClient(ctx, is)

	streamName = RandomStreamName("stream_")
	_, err := client.CreateStream(ctx, &kinesis.CreateStreamInput{
		StreamName: &streamName,
		ShardCount: aws.Int32(n),
	})
	is.NoErr(err)
	WaitStreamActive(ctx, is, client, streamName)

	return streamName, func() {
		_, err := client.DeleteStream(ctx, &kinesis.DeleteStreamInput{
			EnforceConsumerDeletion: aws.Bool(true),
			StreamName:              &streamName,
		})
		is.NoErr(err)
	}
}

// WaitStreamActive waits until the stream is ACTIVE (after creating it or
// changing its shards).
func WaitStreamActive(ctx context.Context, is *is.I, client *kinesis.Client, streamName string) {
	err := backoff.Retry(func() error {
		out, err := client.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: &streamName})
		if err != nil {
			return fmt.Errorf("failed to describe stream: %w", err)
		}
		if out.StreamDescription.StreamStatus != types.StreamStatusActive {
			return fmt.Errorf("stream %s is not active", streamName)
		}
		return nil
	}, backoff.NewExponentialBackOff())
	is.NoErr(err)
}

// OpenShardHashKeys returns the starting hash key of every open shard, by shard
// ID. A record put with ExplicitHashKey set to it lands in that shard.
func OpenShardHashKeys(ctx context.Context, is *is.I, client *kinesis.Client, streamName string) map[string]string {
	out, err := client.ListShards(ctx, &kinesis.ListShardsInput{StreamName: &streamName})
	is.NoErr(err)
	keys := map[string]string{}
	for _, sh := range out.Shards {
		if sh.SequenceNumberRange.EndingSequenceNumber == nil {
			keys[*sh.ShardId] = *sh.HashKeyRange.StartingHashKey
		}
	}
	return keys
}

// PutRecordToHashKey writes one record to the shard that owns hashKey.
func PutRecordToHashKey(ctx context.Context, is *is.I, client *kinesis.Client, streamName, hashKey, data string) {
	_, err := client.PutRecord(ctx, &kinesis.PutRecordInput{
		StreamName:      aws.String(streamName),
		PartitionKey:    aws.String("pk"),
		ExplicitHashKey: aws.String(hashKey),
		Data:            []byte(data),
	})
	is.NoErr(err)
}

func DeleteStream(ctx context.Context, is *is.I, client *kinesis.Client, streamName string) {
	_, err := client.DeleteStream(ctx, &kinesis.DeleteStreamInput{
		EnforceConsumerDeletion: aws.Bool(true),
		StreamName:              &streamName,
	})
	is.NoErr(err)
}

func TeardownDestination(ctx context.Context, is *is.I, con sdk.Destination) {
	err := con.Teardown(ctx)
	is.NoErr(err)
}

func GetTestConfig(streamName string) map[string]string {
	return map[string]string{
		"aws.region":          "us-east-1",
		"aws.accessKeyId":     "accesskeymock",
		"aws.secretAccessKey": "accesssecretmock",
		"aws.url":             LocalstackURL(),
		"streamName":          streamName,
	}
}

// LocalstackURL returns the URL of the localstack instance used by the tests.
// It defaults to http://localhost:4566 and can be overridden with the
// KINESIS_TEST_URL environment variable (useful when that port is taken).
func LocalstackURL() string {
	if u := os.Getenv("KINESIS_TEST_URL"); u != "" {
		return u
	}
	return "http://localhost:4566"
}

// PutRecords writes the records "rec-NNNN" for NNNN in [from, to).
func PutRecords(ctx context.Context, is *is.I, client *kinesis.Client, streamName string, from, to int) {
	for i := from; i < to; i++ {
		_, err := client.PutRecord(ctx, &kinesis.PutRecordInput{
			StreamName:   aws.String(streamName),
			PartitionKey: aws.String("pk"),
			Data:         []byte(fmt.Sprintf("rec-%04d", i)),
		})
		is.NoErr(err)
	}
}

// ConsumerCount returns the number of live enhanced fan-out consumers of the stream.
func ConsumerCount(ctx context.Context, is *is.I, client *kinesis.Client, streamName string) int {
	desc, err := client.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: aws.String(streamName)})
	is.NoErr(err)
	out, err := client.ListStreamConsumers(ctx, &kinesis.ListStreamConsumersInput{
		StreamARN: desc.StreamDescription.StreamARN,
	})
	is.NoErr(err)
	n := 0
	for _, c := range out.Consumers {
		if c.ConsumerStatus != types.ConsumerStatusDeleting {
			n++
		}
	}
	return n
}
