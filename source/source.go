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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/conduitio-labs/conduit-connector-kinesis/common"
	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/oklog/ulid/v2"
	cmap "github.com/orcaman/concurrent-map/v2"
	"gopkg.in/tomb.v2"
)

// defaultResubscribeInterval renews a shard subscription slightly before
// Kinesis ends it (subscriptions last 5 minutes).
const defaultResubscribeInterval = 4*time.Minute + 55*time.Second

// deregisterTimeout bounds how long Teardown waits for a consumer that is still
// being created to become deletable. It stays under the 30 s the SDK allows a
// stuck Open/Read before it skips Teardown.
const deregisterTimeout = 20 * time.Second

type Source struct {
	sdk.UnimplementedSource

	config Config

	// client is the Client for the AWS Kinesis API
	client *kinesis.Client

	// httpClient is the http.Client used for interacting with the kinesis API.
	// We need a custom one so that we can cleanup leaking http connections on
	// the teardown method.
	httpClient *http.Client

	tomb        *tomb.Tomb
	streamMap   cmap.ConcurrentMap[string, *kinesis.SubscribeToShardEventStream]
	buffer      chan opencdc.Record
	consumerARN *string

	// shardClients holds one Kinesis client per shard, for SubscribeToShard
	// and its event stream. The AWS SDK's event stream decoder keeps a
	// buffer in the client, so event streams of one client that are read
	// concurrently race on it (seen with -race, and it can mix up record
	// bytes). It is written by Open before the listeners start and only read
	// afterwards.
	shardClients map[string]*kinesis.Client

	// startingPosition is where each shard subscription starts when no record
	// has been received from that shard yet.
	startingPosition types.StartingPosition

	// subscribedAt is when Open started to subscribe. It anchors a renewed
	// subscription of a shard that has not delivered anything yet, when the
	// source started from LATEST.
	subscribedAt time.Time

	// resubscribeInterval is how long a shard subscription lives before it is
	// renewed. Kinesis ends a subscription after 5 minutes.
	resubscribeInterval time.Duration
}

func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

type Shard struct {
	ShardID     *string
	EventStream *kinesis.SubscribeToShardEventStream
}

type kinesisPosition struct {
	SequenceNumber string `json:"sequenceNumber"`
	ShardID        string `json:"shardId"`
}

func New() sdk.Source {
	return sdk.SourceWithMiddleware(newSource())
}

func newSource() *Source {
	return &Source{
		resubscribeInterval: defaultResubscribeInterval,
		// The connector reads one record at a time, and its Teardown cannot stop
		// the SDK's read-ahead (it calls Read after Teardown). Batching is off
		// by default (sdk.batch.size 0, sdk.batch.delay 0); a pipeline can turn
		// it on with the sdk.batch.* settings. The spec in connector.yaml says
		// the same: make generate reads these defaults.
		config: Config{
			DefaultSourceMiddleware: sdk.DefaultSourceMiddleware{
				SourceWithBatch: sdk.SourceWithBatch{
					BatchSize:  lang.Ptr(0),
					BatchDelay: lang.Ptr(time.Duration(0)),
				},
			},
		},
		httpClient: &http.Client{
			Transport: &http.Transport{},
		},
		// If tomb.Wait() is called and no goroutines are started from it, the tomb will cause a deadlock.
		// This can happen if the source connector has Configure() and then Teardown() methods called.
		// We could wrap tomb in another struct and track there in a boolean and a mutex whether
		// a tomb goroutine was started up, but in this narrow case it is simpler to initialize
		// tomb to nil, start it up on Open(), and check whether tomb is nil or not in Teardown()
		// to prevent the deadlock.
		tomb:      nil,
		buffer:    make(chan opencdc.Record, 100),
		streamMap: cmap.New[*kinesis.SubscribeToShardEventStream](),
	}
}

func (s *Source) Open(ctx context.Context, pos opencdc.Position) (err error) {
	s.client, err = common.NewClient(ctx, s.httpClient, s.config.Config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}

	sdk.Logger(ctx).Info().Msg("created source client")
	// DescribeStream to know that the stream ARN is valid and usable, ie test connection
	streamOutput, err := s.client.DescribeStream(ctx, &kinesis.DescribeStreamInput{
		StreamName: &s.config.StreamName,
	})
	if err != nil {
		return fmt.Errorf("failed to test connection to stream: %w", err)
	}
	sdk.Logger(ctx).Info().Str("streamName", s.config.StreamName).Msg("stream valid")

	consumerResponse, err := s.client.RegisterStreamConsumer(ctx, &kinesis.RegisterStreamConsumerInput{
		StreamARN:    streamOutput.StreamDescription.StreamARN,
		ConsumerName: aws.String("conduit-connector-kinesis-source-" + ulid.Make().String()),
	})
	if err != nil {
		return fmt.Errorf("error registering consumer: %w", err)
	}
	sdk.Logger(ctx).Info().
		Str("consumerName", *consumerResponse.Consumer.ConsumerName).
		Msg("kinesis consumer registered")

	// The consumer exists in AWS from here on, so Teardown must deregister it
	// even if the rest of Open fails or its ctx is cancelled.
	s.consumerARN = consumerResponse.Consumer.ConsumerARN

	if err := s.waitForConsumer(ctx, consumerResponse.Consumer); err != nil {
		return fmt.Errorf("error waiting for consumer: %w", err)
	}

	err = s.subscribeShards(ctx, pos)
	if err != nil {
		return err
	}

	// listenEvents will use tomb.Go, so we initialize it here
	s.tomb = &tomb.Tomb{}
	s.listenEvents(ctx)

	sdk.Logger(ctx).Info().Msg("source ready to be read from")

	return nil
}

func (s *Source) waitForConsumer(ctx context.Context, consumer *types.Consumer) error {
	for count := 1; count <= 5; count++ {
		describedConsumer, err := s.client.DescribeStreamConsumer(ctx, &kinesis.DescribeStreamConsumerInput{
			ConsumerARN: consumer.ConsumerARN,
		})
		if err != nil {
			return fmt.Errorf("failed to describe stream consumer: %w", err)
		}
		if describedConsumer.ConsumerDescription.ConsumerStatus == types.ConsumerStatusActive {
			return nil
		}

		secsToWait := math.Exp2(float64(count))
		sdk.Logger(ctx).Info().
			Str("consumerARN", *consumer.ConsumerARN).
			Float64("seconds", secsToWait).
			Msg("waiting for consumer to be ready")

		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to wait for consumer to be ready: %w", ctx.Err())
		case <-time.After(time.Duration(secsToWait) * time.Second):
			// retry status check
		}
	}

	return fmt.Errorf("consumer wait timed out")
}

func (s *Source) Read(ctx context.Context) (rec opencdc.Record, err error) {
	select {
	case <-ctx.Done():
		return rec, fmt.Errorf("source read timed out: %w", ctx.Err())
	case rec := <-s.buffer:
		return rec, nil
	}
}

func (s *Source) Ack(_ context.Context, _ opencdc.Position) error {
	// kinesis doesn't have any acking system, so we do nothing here.
	return nil
}

func (s *Source) Teardown(ctx context.Context) error {
	var errs []error

	// Stop the listeners first, so that a failure further down cannot leave
	// them running.
	if s.tomb != nil {
		// tomb was setup, there are goroutines ready to be killed
		s.tomb.Kill(nil)
		if err := s.tomb.Wait(); err != nil {
			errs = append(errs, fmt.Errorf("error while waiting listener goroutines to cleanup: %w", err))
		} else {
			sdk.Logger(ctx).Info().Msg("listener goroutines cleaned up")
		}
	}

	for streamTuple := range s.streamMap.IterBuffered() {
		eventStream := streamTuple.Val
		if err := eventStream.Close(); err != nil {
			sdk.Logger(ctx).Err(err).Msg("error closing stream")
		}
	}
	sdk.Logger(ctx).Info().Msg("closed all streams")

	// consumerARN is set as soon as the consumer is registered, so this also
	// cleans up when Open failed halfway.
	if s.consumerARN != nil {
		err := s.deregisterConsumer(ctx)
		if err != nil {
			errs = append(errs, fmt.Errorf(
				"error deregistering stream consumer %s: %w",
				*s.consumerARN, err,
			))
		} else {
			sdk.Logger(ctx).Info().Str("consumerARN", *s.consumerARN).Msg("deregistered stream consumer")
		}
	}

	s.httpClient.CloseIdleConnections()
	sdk.Logger(ctx).Info().Msg("closed httpClient connections")

	return errors.Join(errs...)
}

// deregisterConsumer deregisters the consumer. Kinesis refuses to do that while
// the consumer is still being created (ResourceInUseException), which is the
// case when Open was interrupted right after registering it, so it retries
// until ctx ends or deregisterTimeout passes.
func (s *Source) deregisterConsumer(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, deregisterTimeout)
	defer cancel()

	for {
		_, err := s.client.DeregisterStreamConsumer(ctx, &kinesis.DeregisterStreamConsumerInput{
			ConsumerARN: s.consumerARN,
		})
		var inUse *types.ResourceInUseException
		if err == nil {
			return nil
		}
		if !errors.As(err, &inUse) {
			return fmt.Errorf("deregister consumer: %w", err)
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("deregister consumer: %w", err)
		case <-time.After(time.Second):
		}
	}
}

func toRecords(kinRecords []types.Record, streamName, shardID string) []opencdc.Record {
	sdkRecs := make([]opencdc.Record, 0, len(kinRecords))

	for _, rec := range kinRecords {
		kinPos := kinesisPosition{
			SequenceNumber: *rec.SequenceNumber,
			ShardID:        shardID,
		}

		kinPosBytes, err := json.Marshal(kinPos)
		if err != nil {
			// should never happen
			panic("failed to marshal position")
		}

		sdkRec := sdk.Util.Source.NewRecordCreate(
			opencdc.Position(kinPosBytes),
			opencdc.Metadata{
				"shardId":        "kinesis-" + shardID,
				"sequenceNumber": "kinesis-" + *rec.SequenceNumber,
			},
			opencdc.RawData(kinPosBytes),
			opencdc.RawData(rec.Data),
		)
		sdkRec.Metadata.SetCollection(streamName)

		sdkRecs = append(sdkRecs, sdkRec)
	}

	return sdkRecs
}

func (s *Source) listenEvents(ctx context.Context) {
	for streamTuple := range s.streamMap.IterBuffered() {
		shardID, eventStream := streamTuple.Key, streamTuple.Val

		s.tomb.Go(func() error {
			return s.listenShard(ctx, shardID, eventStream)
		})
	}
}

// listenShard forwards the events of one shard subscription to the buffer
// until the source is torn down. It renews the subscription when Kinesis ends
// it or when it is about to expire.
//
// Invariant 3: a renewed subscription resumes after the last sequence number
// delivered to the buffer, never at LATEST, so the renewal cannot skip records.
// Covered by TestSource_ResubscribeKeepsAllRecords.
func (s *Source) listenShard(ctx context.Context, shardID string, eventStream *kinesis.SubscribeToShardEventStream) error {
	log := sdk.Logger(ctx)

	// lastSeq is the continuation sequence number of the last event whose
	// records were all handed to the buffer. Empty until the first event.
	var lastSeq string

	refresh := time.NewTimer(s.resubscribeInterval)
	defer refresh.Stop()

	resubscribe := func() error {
		if err := eventStream.Close(); err != nil {
			log.Err(err).Str("shardID", shardID).Msg("error closing expired stream")
		}
		var err error
		eventStream, err = s.resubscribeShard(ctx, shardID, lastSeq)
		if err != nil {
			return err
		}
		if !refresh.Stop() {
			select {
			case <-refresh.C:
			default:
			}
		}
		refresh.Reset(s.resubscribeInterval)
		return nil
	}

	// stopped reports whether the source is shutting down. Teardown cancels
	// the Open ctx, which also ends the event stream, so errors seen while
	// stopping are not failures.
	stopped := func() bool {
		select {
		case <-s.tomb.Dying():
			return true
		default:
			return ctx.Err() != nil
		}
	}

	// renew resubscribes the shard. A failure while the source is stopping is
	// not an error; the next loop iteration sees the shutdown signal.
	renew := func() error {
		if err := resubscribe(); err != nil && !stopped() {
			return fmt.Errorf("error resubscribing to shard %s: %w", shardID, err)
		}
		return nil
	}

	for {
		select {
		case event, ok := <-eventStream.Events():
			if !ok || event == nil {
				// the subscription ended, renew it
				if stopped() {
					return nil
				}
				if err := eventStream.Err(); err != nil {
					log.Warn().Err(err).Str("shardID", shardID).Msg("subscription ended with error, resubscribing")
				}
				if err := renew(); err != nil {
					return err
				}
				continue
			}

			subsEvent, ok := event.(*types.SubscribeToShardEventStreamMemberSubscribeToShardEvent)
			if !ok {
				return fmt.Errorf("invalid received event, got %v", event)
			}

			eventValue := subsEvent.Value

			recs := toRecords(eventValue.Records, s.config.StreamName, shardID)
			for _, record := range recs {
				// Select on the shutdown signals: a plain send blocks forever
				// when the buffer is full and nobody reads (Teardown would hang).
				select {
				case s.buffer <- record:
				case <-s.tomb.Dying():
					return nil
				case <-ctx.Done():
					return nil
				}
			}
			if len(recs) > 0 {
				log.Trace().Msg("sent all records")
			}

			// The sequence number of the last record is the exact resume
			// point. The continuation number covers events without records.
			switch {
			case len(eventValue.Records) > 0:
				lastSeq = *eventValue.Records[len(eventValue.Records)-1].SequenceNumber
			case eventValue.ContinuationSequenceNumber != nil:
				lastSeq = *eventValue.ContinuationSequenceNumber
			}
		case <-s.tomb.Dying():
			log.Debug().Msg("tomb kill called, exiting listener goroutine")
			return nil
		case <-ctx.Done():
			log.Debug().Msg("context done, exiting listener goroutine")
			return nil
		case <-refresh.C:
			// refresh the subscription before Kinesis ends it
			if err := renew(); err != nil {
				return err
			}
		}
	}
}

func (s *Source) subscribeShards(ctx context.Context, position opencdc.Position) error {
	var startingPosition types.StartingPosition
	switch {
	case position != nil:
		pos, err := parsePosition(position)
		if err != nil {
			return err
		}

		startingPosition.Type = types.ShardIteratorTypeAfterSequenceNumber
		startingPosition.SequenceNumber = &pos.SequenceNumber
	case s.config.StartFromLatest:
		startingPosition.Type = types.ShardIteratorTypeLatest
	case !s.config.StartFromLatest:
		startingPosition.Type = types.ShardIteratorTypeTrimHorizon
	}

	s.startingPosition = startingPosition
	s.subscribedAt = time.Now()

	logEvt := sdk.Logger(ctx).Info().Str("type", string(startingPosition.Type))
	if seqNum := startingPosition.SequenceNumber; seqNum != nil {
		logEvt = logEvt.Str("sequenceNumber", *seqNum)
	}
	logEvt.Msg("starting position")

	listShardsResponse, err := s.client.ListShards(ctx, &kinesis.ListShardsInput{
		StreamName: &s.config.StreamName,
	})
	if err != nil {
		return fmt.Errorf("error retrieving kinesis shards: %w", err)
	}

	// get iterators for shards
	s.shardClients = make(map[string]*kinesis.Client, len(listShardsResponse.Shards))
	for _, shard := range listShardsResponse.Shards {
		shardClient, err := common.NewClient(ctx, s.httpClient, s.config.Config)
		if err != nil {
			return fmt.Errorf("failed to create client for shard %s: %w", *shard.ShardId, err)
		}
		s.shardClients[*shard.ShardId] = shardClient

		subscriptionResponse, err := shardClient.SubscribeToShard(ctx, &kinesis.SubscribeToShardInput{
			ConsumerARN:      s.consumerARN,
			ShardId:          shard.ShardId,
			StartingPosition: &startingPosition,
		})
		if err != nil {
			return fmt.Errorf("error creating stream subscription: %w", err)
		}

		s.streamMap.Set(*shard.ShardId, subscriptionResponse.GetStream())
		sdk.Logger(ctx).Info().Str("shardID", *shard.ShardId).Msg("subscribed to shard")
	}

	return nil
}

// resubscribeShard subscribes to a shard again. It resumes after lastSeq when
// the shard delivered something, otherwise it uses the position Open started
// from.
func (s *Source) resubscribeShard(ctx context.Context, shardID, lastSeq string) (*kinesis.SubscribeToShardEventStream, error) {
	startingPosition := s.startingPosition
	switch {
	case lastSeq != "":
		startingPosition = types.StartingPosition{
			Type:           types.ShardIteratorTypeAfterSequenceNumber,
			SequenceNumber: &lastSeq,
		}
	case startingPosition.Type == types.ShardIteratorTypeLatest:
		// Nothing arrived on this shard yet. LATEST now would skip what was
		// written since the subscription started, so anchor on the time Open
		// subscribed. The margin covers clock skew with the service; a
		// duplicate is acceptable, a skipped record is not.
		startingPosition = types.StartingPosition{
			Type:      types.ShardIteratorTypeAtTimestamp,
			Timestamp: aws.Time(s.subscribedAt.Add(-5 * time.Second)),
		}
	}

	subscriptionResponse, err := s.shardClients[shardID].SubscribeToShard(ctx, &kinesis.SubscribeToShardInput{
		ConsumerARN:      s.consumerARN,
		ShardId:          aws.String(shardID),
		StartingPosition: &startingPosition,
	})
	if err != nil {
		return nil, fmt.Errorf("error creating stream subscription: %w", err)
	}

	stream := subscriptionResponse.GetStream()
	s.streamMap.Set(shardID, stream)
	sdk.Logger(ctx).Info().Str("shardID", shardID).Msg("resubscribed to shard")
	return stream, nil
}

func parsePosition(pos opencdc.Position) (kinesisPosition, error) {
	var kinPos kinesisPosition
	err := json.Unmarshal(pos, &kinPos)
	if err != nil {
		return kinPos, fmt.Errorf("failed to parse sdk position: %w", err)
	}

	return kinPos, nil
}
