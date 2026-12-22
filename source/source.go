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
	"math/big"
	"net/http"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/smithy-go/middleware"
	"github.com/conduitio-labs/conduit-connector-kinesis/common"
	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/oklog/ulid/v2"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/rs/zerolog"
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
	buffer      chan bufferItem
	consumerARN *string

	// mu guards shardClients, started and drained, which listeners change
	// while they start the child shards of a drained shard.
	mu sync.Mutex

	// shardClients holds one Kinesis client per shard, for SubscribeToShard
	// and its event stream. The AWS SDK's event stream decoder keeps a
	// buffer in the client, so event streams of one client that are read
	// concurrently race on it (seen with -race, and it can mix up record
	// bytes).
	shardClients map[string]*kinesis.Client
	// launched is true once a listener was started; tomb.Wait would deadlock
	// before that.
	launched bool
	// stopKeeper ends the keeper goroutine (see subscribeShards). Closed by
	// Teardown.
	stopKeeper     chan struct{}
	stopKeeperOnce sync.Once
	// started is the set of shards that have a listener.
	started map[string]bool
	// drained is the set of closed shards whose records were all read.
	drained map[string]bool
	// drainedAt is the verified time (see shardPosition) of the shards this
	// process drained, which their child shards are checked with.
	drainedAt map[string]*time.Time

	// retention is the stream's retention period, from DescribeStream in
	// Open.
	retention time.Duration

	// firstRun is true when Conduit called LifecycleOnCreated on this
	// instance: the connector had never been started before (Conduit calls it
	// only while the connector has no last active config, which it persists
	// before Open). Written by LifecycleOnCreated before Open.
	firstRun bool

	// state is what Open resumed from. It is written by Open before the
	// listeners start and only read afterwards.
	state resumeState

	// trk builds the position of every record. Only Read uses it.
	trk *tracker

	// resubscribeInterval is how long a shard subscription lives before it is
	// renewed. Kinesis ends a subscription after 5 minutes.
	resubscribeInterval time.Duration

	// now is the host clock. A field so tests can skew it.
	now func() time.Time
}

// bufferItem is what listeners hand to Read: a record, a continuation number,
// or the news that a shard is drained. They share one channel, so Read sees
// them in the order the listeners produced them.
type bufferItem struct {
	rec     opencdc.Record
	shardID string
	// seq is the sequence number of rec.
	seq string
	// cont is a continuation sequence number up to which every record of the
	// shard was handed to the buffer (see shardPosition); rec is unset.
	cont string
	// done marks shardID as drained; rec is unset.
	done bool
	// at is the AWS time that comes with the item: the arrival time of rec,
	// the start of the subscription that sent cont, or the verified time of a
	// drained shard. Nil when unknown.
	at *time.Time
}

func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

func New() sdk.Source {
	return sdk.SourceWithMiddleware(newSource())
}

func newSource() *Source {
	return &Source{
		resubscribeInterval: defaultResubscribeInterval,
		now:                 time.Now,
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
		tomb:         nil,
		buffer:       make(chan bufferItem, 100),
		streamMap:    cmap.New[*kinesis.SubscribeToShardEventStream](),
		shardClients: map[string]*kinesis.Client{},
		started:      map[string]bool{},
		drained:      map[string]bool{},
		drainedAt:    map[string]*time.Time{},
	}
}

// LifecycleOnCreated records that this is the first run of the connector.
//
// Conduit calls it after Configure and before Open, only when the connector
// has no last active config (pkg/connector/source.go, Open: triggerLifecycleEvent
// is called with LastActiveConfig.Settings, nil for a new connector) and
// persists that config as soon as the hook returns. Open then knows, with no
// saved position, whether nothing has run yet (start at the tip is safe) or
// the pipeline has run without acknowledging a record (it is not).
func (s *Source) LifecycleOnCreated(context.Context, config.Config) error {
	s.firstRun = true
	return nil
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

	// The retention checks compare against it. Kinesis's minimum, 24 hours,
	// is the strictest assumption when the response does not say.
	s.retention = 24 * time.Hour
	if h := aws.ToInt32(streamOutput.StreamDescription.RetentionPeriodHours); h > 0 {
		s.retention = time.Duration(h) * time.Hour
	}

	// Resolve the position before anything is created in AWS: a position that
	// cannot be used must stop Open without side effects.
	if err := s.resolveOpenPosition(ctx, pos); err != nil {
		return err
	}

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

	err = s.subscribeShards(ctx)
	if err != nil {
		return err
	}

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

// Read returns the next record. It is the only place that builds positions:
// the position of a record is the per-shard progress after that record in the
// order Read returns records (see the position format in position.go).
//
// Invariant 2: a record's position never moves a shard back, and it includes
// only records that Read already returned, so resuming from it re-reads
// everything that was not yet returned.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	// dying is nil (blocks forever) until the listeners run.
	var dying <-chan struct{}
	if s.tomb != nil {
		dying = s.tomb.Dying()
	}

	for {
		select {
		case <-ctx.Done():
			return opencdc.Record{}, fmt.Errorf("source read timed out: %w", ctx.Err())
		case <-dying:
			// A listener that failed must not leave the pipeline waiting
			// for records that will never come. A plain Teardown kills the
			// tomb without an error.
			if err := s.tomb.Err(); err != nil && !errors.Is(err, tomb.ErrStillAlive) {
				return opencdc.Record{}, fmt.Errorf("shard listener failed: %w", err)
			}
			dying = nil
		case item := <-s.buffer:
			if item.done {
				s.trk.markDone(item.shardID, item.at)
				continue
			}
			if item.cont != "" {
				// Reaches a saved position with the next record Read returns,
				// from any shard, once Conduit acknowledges it.
				s.trk.continueAt(item.shardID, item.cont, *item.at)
				continue
			}
			if err := s.trk.advance(item.shardID, item.seq); err != nil {
				return opencdc.Record{}, err
			}
			rec := item.rec
			rec.Position = s.trk.encode()
			return rec, nil
		}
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
	s.mu.Lock()
	launched := s.launched
	s.mu.Unlock()
	if s.tomb != nil {
		s.tomb.Kill(nil)
	}
	if s.stopKeeper != nil {
		s.stopKeeperOnce.Do(func() { close(s.stopKeeper) })
	}
	if s.tomb != nil && launched {
		// goroutines were started, wait for them (Wait deadlocks otherwise)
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
			// A second Teardown has nothing left to deregister.
			s.consumerARN = nil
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

// toItems converts Kinesis records of one shard. The record key is the shard
// and sequence number of the record (what 0.2.x used as its position too); the
// position is added by Read.
func toItems(kinRecords []types.Record, streamName, shardID string) []bufferItem {
	items := make([]bufferItem, 0, len(kinRecords))

	for _, rec := range kinRecords {
		key, err := json.Marshal(legacyPosition{
			SequenceNumber: *rec.SequenceNumber,
			ShardID:        shardID,
		})
		if err != nil {
			// should never happen
			panic("failed to marshal record key")
		}

		sdkRec := sdk.Util.Source.NewRecordCreate(
			nil, // set by Read
			opencdc.Metadata{
				"shardId":        "kinesis-" + shardID,
				"sequenceNumber": "kinesis-" + *rec.SequenceNumber,
			},
			opencdc.RawData(key),
			opencdc.RawData(rec.Data),
		)
		sdkRec.Metadata.SetCollection(streamName)

		items = append(items, bufferItem{rec: sdkRec, shardID: shardID, seq: *rec.SequenceNumber})
	}

	return items
}

// savedSequence is the sequence number the position Open resumed from holds for
// the shard, nil when it has none (a shard that is new, or has delivered
// nothing).
func (s *Source) savedSequence(shardID string) (*big.Int, error) {
	sp, ok := s.state.pos.Shards[shardID]
	if !ok || sp.SequenceNumber == "" {
		return nil, nil //nolint:nilnil // nil means "nothing delivered yet"
	}
	n, err := parseSequenceNumber(sp.SequenceNumber)
	if err != nil {
		return nil, fmt.Errorf("shard %s: saved position: %w", shardID, err)
	}
	return n, nil
}

// newItems drops the items whose sequence number is not above *last (records
// that were already handed to the buffer; Kinesis does not send these, but a
// repeat must not reach Read, which refuses a shard that goes backwards) and
// advances *last past the kept ones. repeated is the number dropped.
func newItems(items []bufferItem, last **big.Int) (kept []bufferItem, repeated int, err error) {
	for _, item := range items {
		n, err := parseSequenceNumber(item.seq)
		if err != nil {
			return nil, 0, err
		}
		if *last != nil && n.Cmp(*last) <= 0 {
			repeated++
			continue
		}
		*last = n
		kept = append(kept, item)
	}
	return kept, repeated, nil
}

// send hands an item to Read. It selects on the shutdown signals: a plain send
// blocks forever when the buffer is full and nobody reads (Teardown would
// hang). It reports false when the source is shutting down.
func (s *Source) send(ctx context.Context, item bufferItem) bool {
	select {
	case s.buffer <- item:
		return true
	case <-s.tomb.Dying():
		return false
	case <-ctx.Done():
		return false
	}
}

// listenShard forwards the events of one shard subscription to the buffer
// until the source is torn down or the shard is drained. It renews the
// subscription when Kinesis ends it or when it is about to expire.
//
// Invariant 3: a renewed subscription resumes at the last record delivered to
// the buffer, or after a continuation number Kinesis sent while it was caught
// up with the shard, never at LATEST, so the renewal cannot skip records.
// Covered by TestSource_ResubscribeKeepsAllRecords and
// TestSource_IdleRenewalFromContinuation.
//
// Invariant 3, expiry: a subscription that starts AT a record's sequence number
// (a resume from a saved position, or a renewal after records) must deliver
// that record first (verifyResume). Otherwise the record expired, records after
// it may have expired with it, and the listener fails with
// kinesis.position_expired instead of reading on from wherever Kinesis chose to
// start. A renewal after a continuation number has no record to verify;
// renewalFromContinuation checks its age against the retention period by
// AWS's clock instead, so a listener that was blocked for a long time (a
// stalled Read) falls back to its last record or fails closed.
//
// The shard's verified time, which its child shards are checked with, moves
// with the arrival time of its records and, for events that show the
// subscription caught up, with openAt, never with subAt: Kinesis keeps sending
// caught-up events on a shard that was already closed, and a subscription that
// started after the split says nothing about when the children's first records
// arrived.
//
// start is where the shard's first subscription began, and subAt when, by
// AWS's clock (the Date header of the SubscribeToShard response; nil when it
// had none). openAt is a time, by AWS's clock and no later than subAt, at which
// the shard was listed open (the Date of the ListShards response read before
// subscribing); nil when it was closed or the time is unknown.
func (s *Source) listenShard(
	ctx context.Context,
	shardID string,
	eventStream *kinesis.SubscribeToShardEventStream,
	start types.StartingPosition,
	subAt *time.Time,
	openAt *time.Time,
) error {
	l, err := s.newShardListener(ctx, shardID, eventStream, start, subAt, openAt)
	if err != nil {
		return err
	}
	defer l.refresh.Stop()

	for {
		select {
		case event, ok := <-l.stream.Events():
			if !ok || event == nil {
				done, err := l.streamEnded()
				if err != nil || done {
					return err
				}
				continue
			}
			done, err := l.handle(event)
			if err != nil || done {
				return err
			}
		case <-s.tomb.Dying():
			l.log.Debug().Msg("tomb kill called, exiting listener goroutine")
			return nil
		case <-ctx.Done():
			l.log.Debug().Msg("context done, exiting listener goroutine")
			return nil
		case <-l.refresh.C:
			// refresh the subscription before Kinesis ends it
			if err := l.renew(l.check()); err != nil {
				return err
			}
		}
	}
}

// shardListener is the state of one listenShard goroutine.
type shardListener struct {
	s       *Source
	ctx     context.Context //nolint:containedctx // the listener goroutine's context, as listenShard got it
	log     *zerolog.Logger
	shardID string
	stream  *kinesis.SubscribeToShardEventStream
	refresh *time.Timer

	// subAt is when the current subscription started, by AWS's clock, and
	// openAt when the shard was last listed open before it (see listenShard).
	// nextOpenAt is that time for the next subscription, from check.
	subAt, openAt, nextOpenAt *time.Time

	// resume is where a renewed subscription starts: AT the last record
	// handed to the buffer, AFTER the continuation number of an event without
	// records, or where the shard started.
	resume types.StartingPosition
	// resumeCont is whether resume is a continuation number, and contAt the
	// AWS time that vouches for it: every record after it arrived after
	// contAt. Renewals check contAt against the retention period.
	resumeCont bool
	contAt     *time.Time
	// pending is the sequence number the current subscription started AT and
	// has not delivered yet; empty when it started anywhere else.
	pending string
	// subRecords counts the records the current subscription delivered.
	subRecords int
	// lastDelivered is the sequence number of the last record handed to the
	// buffer (nil before the first). Records of a shard are in increasing
	// order, so anything at or below it was delivered already.
	//
	// It starts at the saved sequence number of the shard: a repeat of a
	// record the saved position already covers must be dropped here, not
	// reach Read, which refuses a shard that goes backwards
	// (kinesis.position_regression).
	lastDelivered *big.Int
	// verifiedAt is the shard's verified time (see shardPosition): no record
	// of the shard after the resume point, and none of its child shards,
	// arrived before it.
	verifiedAt *time.Time
	// sent is the continuation number last handed to the buffer, with its
	// time.
	sent sentContinuation
}

func (s *Source) newShardListener(
	ctx context.Context,
	shardID string,
	eventStream *kinesis.SubscribeToShardEventStream,
	start types.StartingPosition,
	subAt, openAt *time.Time,
) (*shardListener, error) {
	lastDelivered, err := s.savedSequence(shardID)
	if err != nil {
		return nil, err
	}
	resumeCont, contAt := s.continuationStart(shardID, start)
	return &shardListener{
		s:             s,
		ctx:           ctx,
		log:           sdk.Logger(ctx),
		shardID:       shardID,
		stream:        eventStream,
		refresh:       time.NewTimer(s.resubscribeInterval),
		subAt:         subAt,
		openAt:        openAt,
		resume:        start,
		resumeCont:    resumeCont,
		contAt:        contAt,
		pending:       atSequence(start),
		lastDelivered: lastDelivered,
		verifiedAt:    copyTime(s.state.pos.Shards[shardID].VerifiedAt),
	}, nil
}

// parentBound is the verified time a drained shard passes to its child
// shards: no record of a child arrived before it. The shard was listed open at
// openAt, before the current subscription started, and its children's records
// arrive after it closed, so openAt bounds them. It is the Date of a ListShards
// response, the clock the children are checked with (checkRetained); the
// arrival times of the shard's records are stamped by AWS's own clock and are
// never used (see shardPosition.VerifiedAt).
func (l *shardListener) parentBound() *time.Time {
	// guard: parent-bound-date-frame tests=TestListenShard_ParentBoundDateFrame
	return laterOf(copyTime(l.verifiedAt), l.openAt)
}

// stopped reports whether the source is shutting down. Teardown cancels the
// Open ctx, which also ends the event stream, so errors seen while stopping
// are not failures.
func (l *shardListener) stopped() bool {
	select {
	case <-l.s.tomb.Dying():
		return true
	default:
		return l.ctx.Err() != nil
	}
}

// check lists the shards before a renewal. It checks a continuation number
// resume point against the retention period (renewalFromContinuation), falling
// back AT the last record handed to the buffer when it is too old, and sets
// nextOpenAt to the time at which the shard was listed open (nil when it was
// not).
func (l *shardListener) check() error {
	l.nextOpenAt = nil
	listing, now, err := l.s.listShardsWithTime(l.ctx)
	if err != nil {
		return fmt.Errorf("error listing shards: %w", err)
	}
	if l.resumeCont {
		next, err := renewalFromContinuation(l.shardID, l.resume, l.contAt, l.lastDelivered, now, l.s.retention)
		if err != nil {
			return err
		}
		if next.Type != l.resume.Type {
			l.log.Warn().Str("shardID", l.shardID).Str("continuationSequenceNumber", aws.ToString(l.resume.SequenceNumber)).
				Msg("the continuation number is too old to renew after; renewing at the last record, which the subscription verifies")
			l.resume = next
			l.pending = atSequence(next)
			l.resumeCont, l.contAt = false, nil
		}
	}
	if now != nil && shardOpen(listing, l.shardID) {
		l.nextOpenAt = now
	}
	return nil
}

// renew resubscribes the shard with the result of check. A failure while the
// source is stopping is not an error; the next loop iteration sees the
// shutdown signal.
func (l *shardListener) renew(err error) error {
	if err == nil {
		err = l.resubscribe()
	}
	if err != nil && !l.stopped() {
		return fmt.Errorf("error resubscribing to shard %s: %w", l.shardID, err)
	}
	return nil
}

func (l *shardListener) resubscribe() error {
	if err := l.stream.Close(); err != nil {
		l.log.Err(err).Str("shardID", l.shardID).Msg("error closing expired stream")
	}
	// Keep the old stream when this fails: a nil stream would panic in the
	// loop.
	next, nextAt, err := l.s.resubscribeShard(l.ctx, l.shardID, l.resume)
	if err != nil {
		return err
	}
	l.stream = next
	l.subAt = nextAt
	l.openAt = l.nextOpenAt
	l.pending = atSequence(l.resume)
	l.subRecords = 0
	if !l.refresh.Stop() {
		select {
		case <-l.refresh.C:
		default:
		}
	}
	l.refresh.Reset(l.s.resubscribeInterval)
	return nil
}

// streamEnded handles the end of the current subscription: it checks the
// resume point before onStreamEnded looks for records after it, then renews.
// It reports done when the listener is finished.
func (l *shardListener) streamEnded() (bool, error) {
	if err := l.check(); err != nil {
		if l.stopped() {
			return true, nil
		}
		return true, fmt.Errorf("error resubscribing to shard %s: %w", l.shardID, err)
	}
	finished, err := l.s.onStreamEnded(l.ctx, l.shardID, l.stream, l.resume, l.pending, l.subRecords, l.parentBound(), l.stopped)
	if err != nil || finished {
		return true, err
	}
	return false, l.renew(nil)
}

// handle handles one event of the subscription. It reports done when the
// listener is finished.
func (l *shardListener) handle(event types.SubscribeToShardEventStream) (bool, error) {
	subsEvent, ok := event.(*types.SubscribeToShardEventStreamMemberSubscribeToShardEvent)
	if !ok {
		return true, fmt.Errorf("invalid received event, got %v", event)
	}

	eventValue := subsEvent.Value
	records := eventValue.Records

	if l.pending != "" && len(records) > 0 {
		var err error
		if records, err = verifiedRecords(l.shardID, l.pending, records); err != nil {
			return true, err
		}
		l.pending = ""
	}

	items, repeated, err := newItems(toItems(records, l.s.config.StreamName, l.shardID), &l.lastDelivered)
	if err != nil {
		return true, fmt.Errorf("shard %s: %w", l.shardID, err)
	}
	if repeated > 0 {
		l.log.Warn().Str("shardID", l.shardID).Int("records", repeated).
			Msg("Kinesis sent records of this shard again, ignoring them")
	}
	for _, item := range items {
		if !l.s.send(l.ctx, item) {
			return true, nil
		}
	}
	if len(items) > 0 {
		l.log.Trace().Msg("sent all records")
	}
	l.subRecords += len(items)

	// The last record handed to the buffer is the exact resume point, and a
	// renewal starts AT it so that it can be verified again. An event without
	// records that Kinesis sent while caught up with the shard moves the
	// resume point to its continuation number instead (caughtUp), so an idle
	// shard, whose last record may age out of the stream, renews without
	// depending on that record.
	switch {
	case len(items) > 0:
		// guard: renew-at-last-record tests=TestSource_RenewalDetectsClampedSequenceNumber
		l.resume = atRecord(items[len(items)-1].seq)
		l.resumeCont, l.contAt = false, nil
	case upToDate(eventValue, l.pending):
		// Nothing of the shard after the resume point existed when the event
		// was sent, which was after the subscription started: what comes
		// later arrives after subAt. The records of a child shard arrive
		// after the shard closed, which is after openAt, when it was listed
		// open.
		l.verifiedAt = laterOf(l.verifiedAt, l.openAt)
		if !continuationUsable(eventValue.ContinuationSequenceNumber, l.lastDelivered) {
			break
		}
		// guard: renew-after-continuation tests=TestSource_IdleRenewalFromContinuation
		l.resume = types.StartingPosition{
			Type:           types.ShardIteratorTypeAfterSequenceNumber,
			SequenceNumber: eventValue.ContinuationSequenceNumber,
		}
		l.resumeCont, l.contAt = true, laterOf(copyTime(l.openAt), l.subAt)
		if !l.s.sendContinuation(l.ctx, l.shardID, aws.ToString(eventValue.ContinuationSequenceNumber), l.openAt, &l.sent) {
			return true, nil
		}
	}

	// Kinesis lists the child shards in the last event of a closed shard.
	if len(eventValue.ChildShards) > 0 {
		// guard: resume-record-before-close tests=TestListenShard_ResumeRecordMissingAtShardEnd
		if l.pending != "" {
			return true, resumeGapError(l.shardID, l.pending, "")
		}
		return true, l.s.finishShard(l.ctx, l.shardID, l.stream, l.parentBound())
	}
	return false, nil
}

// upToDate reports whether an event shows that the subscription has read
// everything the shard has: it has no records, Kinesis says the subscription
// is not behind the shard (MillisBehindLatest 0), and the subscription has no
// unverified resume record (pending). The final event of a closed shard (the
// one with ChildShards) is never up to date: the shard is closed, and the
// event says nothing about the time of its children's records.
func upToDate(ev types.SubscribeToShardEvent, pending string) bool {
	if pending != "" || len(ev.Records) > 0 {
		return false
	}
	// guard: final-event-not-up-to-date tests=TestListenShard_FinalEventKeepsParentTime|TestCaughtUp
	if len(ev.ChildShards) > 0 {
		return false
	}
	// guard: continuation-up-to-date tests=TestCaughtUp|TestListenShard_ContinuationOnlyWhenCaughtUp
	if ev.MillisBehindLatest == nil || *ev.MillisBehindLatest != 0 {
		return false
	}
	return true
}

// caughtUp reports whether an event's continuation number is a resume point
// that needs no verification: the event is upToDate, and the number is not
// behind the last record handed to the buffer (localstack sends the
// subscription's starting point, or "0").
func caughtUp(ev types.SubscribeToShardEvent, pending string, lastDelivered *big.Int) bool {
	return upToDate(ev, pending) && continuationUsable(ev.ContinuationSequenceNumber, lastDelivered)
}

// verifiedRecords checks the first records of a subscription that started AT
// the sequence number pending (verifyResume) and returns them without the
// resume record and anything before it: those were delivered before (they are
// in the saved position or already in the buffer); only the proof was needed.
func verifiedRecords(shardID, pending string, records []types.Record) ([]types.Record, error) {
	if err := verifyResume(shardID, pending, aws.ToString(records[0].SequenceNumber)); err != nil {
		return nil, err
	}
	return dropThrough(records, pending), nil
}

// sentContinuation is the continuation number a listener last handed to the
// buffer and the time it came with.
type sentContinuation struct {
	cont string
	at   *time.Time
}

// sendContinuation hands a continuation number to the buffer, so that it is
// saved with the position and a restart can resume there too. Without a time
// at which the shard was listed open (subAt here, openAt in listenShard) it
// could not be checked against the retention period then, so it is not saved. A number and time that were sent already
// are not sent again. It reports false when the source is shutting down.
func (s *Source) sendContinuation(ctx context.Context, shardID, cont string, subAt *time.Time, sent *sentContinuation) bool {
	if subAt == nil || (cont == sent.cont && sent.at != nil && sent.at.Equal(*subAt)) {
		return true
	}
	if !s.send(ctx, bufferItem{shardID: shardID, cont: cont, at: copyTime(subAt)}) {
		return false
	}
	*sent = sentContinuation{cont: cont, at: copyTime(subAt)}
	return true
}

// continuationStart reports whether a listener starts after the shard's saved
// continuation number (resolvePosition chose it), and the saved time that
// vouches for it.
func (s *Source) continuationStart(shardID string, start types.StartingPosition) (bool, *time.Time) {
	sp := s.state.pos.Shards[shardID]
	if start.Type != types.ShardIteratorTypeAfterSequenceNumber || sp.Continuation == "" ||
		aws.ToString(start.SequenceNumber) != sp.Continuation {
		return false, nil
	}
	return true, copyTime(sp.VerifiedAt)
}

// shardOpen reports whether the listing has the shard and shows it open (no
// ending sequence number).
func shardOpen(listing []types.Shard, shardID string) bool {
	for _, sh := range listing {
		if aws.ToString(sh.ShardId) == shardID {
			return sh.SequenceNumberRange == nil || sh.SequenceNumberRange.EndingSequenceNumber == nil
		}
	}
	return false
}

// dropThrough drops the leading records whose sequence number is not above seq,
// a valid sequence number (verifyResume parsed it).
func dropThrough(records []types.Record, seq string) []types.Record {
	limit, _ := parseSequenceNumber(seq)
	for len(records) > 0 {
		n, err := parseSequenceNumber(aws.ToString(records[0].SequenceNumber))
		if err != nil || n.Cmp(limit) > 0 {
			break
		}
		records = records[1:]
	}
	return records
}

// atRecord is the starting position AT a record's sequence number.
func atRecord(seq string) types.StartingPosition {
	return types.StartingPosition{Type: types.ShardIteratorTypeAtSequenceNumber, SequenceNumber: &seq}
}

// atSequence is the sequence number of an AT_SEQUENCE_NUMBER start, the record
// that subscription must deliver first; empty for any other start.
func atSequence(p types.StartingPosition) string {
	if p.Type != types.ShardIteratorTypeAtSequenceNumber {
		return ""
	}
	return aws.ToString(p.SequenceNumber)
}

// onStreamEnded handles a subscription that ended. It reports finished when the
// listener is done: the source is stopping, or the shard is drained (and was
// finished). Otherwise the caller renews the subscription.
func (s *Source) onStreamEnded(
	ctx context.Context,
	shardID string,
	eventStream *kinesis.SubscribeToShardEventStream,
	resume types.StartingPosition,
	pending string,
	subRecords int,
	verifiedAt *time.Time,
	stopped func() bool,
) (finished bool, err error) {
	if stopped() {
		return true, nil
	}
	if err := eventStream.Err(); err != nil {
		sdk.Logger(ctx).Warn().Err(err).Str("shardID", shardID).Msg("subscription ended with error, resubscribing")
		return false, nil
	}
	if subRecords > 0 {
		return false, nil
	}

	// A subscription that ended cleanly without a record. That is also how an
	// idle open shard looks, and wrongly declaring a shard drained would skip
	// its remaining records, so ask the shard itself.
	exhausted, err := s.shardExhausted(ctx, shardID, resume, pending)
	if err != nil {
		if stopped() {
			return true, nil
		}
		return true, fmt.Errorf("error checking whether shard %s is drained: %w", shardID, err)
	}
	if exhausted {
		// A closed shard that has nothing at or after the resume record:
		// the record expired and so may have the ones after it.
		// guard: resume-record-before-drain tests=TestOnStreamEnded_ResumeRecordMissingFromClosedShard
		if pending != "" {
			return true, resumeGapError(shardID, pending, "")
		}
		return true, s.finishShard(ctx, shardID, eventStream, verifiedAt)
	}
	return false, nil
}

// usableSequenceNumber reports whether a continuation sequence number can be
// resumed from. Localstack sends "0" at the end of a closed shard; no real
// sequence number is 0.
func usableSequenceNumber(seq *string) bool {
	if seq == nil {
		return false
	}
	n, err := parseSequenceNumber(*seq)
	return err == nil && n.Sign() > 0
}

// continuationUsable reports whether a subscription can be renewed after the
// continuation sequence number seq: it is a real sequence number and not
// behind last, the last record handed to the buffer (nil when there is none).
func continuationUsable(seq *string, last *big.Int) bool {
	if !usableSequenceNumber(seq) {
		return false
	}
	if last == nil {
		return true
	}
	n, _ := parseSequenceNumber(*seq) // usableSequenceNumber parsed it
	return n.Cmp(last) >= 0
}

// finishShard handles a closed shard whose records were all read: it tells
// Read to mark the shard done, then starts the child shards that no longer
// wait for a parent. verifiedAt is the shard's verified time (see
// shardPosition), which the child shards are checked with.
//
// Invariant 4: the done marker is queued before any record of a child shard
// (children start only below), so in every position a child has progress, its
// parents are done, and a resume reads parents before children.
func (s *Source) finishShard(ctx context.Context, shardID string, eventStream *kinesis.SubscribeToShardEventStream, verifiedAt *time.Time) error {
	if err := eventStream.Close(); err != nil {
		sdk.Logger(ctx).Err(err).Str("shardID", shardID).Msg("error closing stream of drained shard")
	}
	if !s.send(ctx, bufferItem{shardID: shardID, done: true, at: copyTime(verifiedAt)}) {
		return nil
	}
	s.mu.Lock()
	s.drained[shardID] = true
	s.drainedAt[shardID] = copyTime(verifiedAt)
	s.mu.Unlock()
	sdk.Logger(ctx).Info().Str("shardID", shardID).Msg("shard drained")

	listing, serverNow, err := s.listShardsWithTime(ctx)
	if err != nil {
		select {
		case <-s.tomb.Dying():
			return nil
		case <-ctx.Done():
			return nil
		default:
		}
		return fmt.Errorf("error listing shards after shard %s was drained: %w", shardID, err)
	}
	return s.startReady(ctx, listing, false, serverNow)
}

// maxExhaustChecks bounds the GetRecords calls of one shardExhausted check.
const maxExhaustChecks = 50

// shardExhausted reports whether the shard is closed and has no record after
// the position the listener has reached. GetRecords is the authority: it
// returns no next iterator only at the end of a closed shard, and any record it
// finds means the shard is not drained. When the check cannot settle (too many
// empty batches) it answers false, which only makes the listener subscribe
// again.
//
// resume is where the listener would subscribe next and pending the resume
// record it has not seen yet (see listenShard). With pending set the check
// starts AT that record, so a record it finds is the one the next subscription
// verifies.
func (s *Source) shardExhausted(ctx context.Context, shardID string, resume types.StartingPosition, pending string) (bool, error) {
	from := resume
	switch {
	case from.Type == types.ShardIteratorTypeAtSequenceNumber && pending == "":
		// That record was delivered; only what comes after it counts.
		from = types.StartingPosition{Type: types.ShardIteratorTypeAfterSequenceNumber, SequenceNumber: from.SequenceNumber}
	case from.Type == types.ShardIteratorTypeLatest:
		anchored, err := s.anchoredLatest(shardID)
		if err != nil {
			return false, err
		}
		from = anchored
	}

	it, err := s.client.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
		StreamName:             &s.config.StreamName,
		ShardId:                &shardID,
		ShardIteratorType:      from.Type,
		StartingSequenceNumber: from.SequenceNumber,
		Timestamp:              from.Timestamp,
	})
	if err != nil {
		return false, fmt.Errorf("get shard iterator: %w", subscribeError(shardID, from.SequenceNumber, err))
	}

	iterator := it.ShardIterator
	for i := 0; i < maxExhaustChecks && iterator != nil; i++ {
		out, err := s.client.GetRecords(ctx, &kinesis.GetRecordsInput{
			ShardIterator: iterator,
		})
		if err != nil {
			return false, fmt.Errorf("get records: %w", err)
		}
		if len(out.Records) > 0 {
			return false, nil
		}
		iterator = out.NextShardIterator
	}
	return iterator == nil, nil
}

// listShardsWithTime is listShards that also returns the Kinesis service's
// clock: the Date header of the first response (nil when it had none). The
// AWS SDK reads it for its own clock-skew correction.
func (s *Source) listShardsWithTime(ctx context.Context) ([]types.Shard, *time.Time, error) {
	var shards []types.Shard
	var now *time.Time
	var token *string
	for {
		in := &kinesis.ListShardsInput{}
		if token != nil {
			// NextToken excludes the other parameters.
			in.NextToken = token
		} else {
			in.StreamName = &s.config.StreamName
		}
		out, err := s.client.ListShards(ctx, in)
		if err != nil {
			return nil, nil, fmt.Errorf("list shards: %w", err)
		}
		if now == nil {
			if now, err = s.serverTime(out.ResultMetadata); err != nil {
				return nil, nil, fmt.Errorf("list shards: %w", err)
			}
		}
		shards = append(shards, out.Shards...)
		if out.NextToken == nil {
			return shards, now, nil
		}
		token = out.NextToken
	}
}

// resolveOpenPosition validates the position Open resumes from against the
// stream's shards and sets up the state to resume from.
func (s *Source) resolveOpenPosition(ctx context.Context, position opencdc.Position) error {
	// The response's Date header is taken before any shard is subscribed, so
	// a start from LATEST is anchored no later than the subscriptions begin.
	listing, serverNow, err := s.listShardsWithTime(ctx)
	if err != nil {
		return fmt.Errorf("error retrieving kinesis shards: %w", err)
	}

	exp := expiry{now: serverNow, retention: s.retention}
	st, err := resolvePosition(listing, position, s.config.StartFromLatest, s.firstRun, s.now(), exp)
	if err != nil {
		return err
	}
	s.state = st
	s.trk = newTracker(st.pos)
	s.mu.Lock()
	for id, sp := range st.pos.Shards {
		if sp.Done {
			s.drained[id] = true
		}
	}
	s.mu.Unlock()

	// The shards that start now, checked before anything is created in AWS;
	// startReady checks them again against a later listing.
	for _, sh := range s.readyShards(listing, map[string]bool{}) {
		if err := s.checkStart(sh, true, exp); err != nil {
			return err
		}
	}

	sdk.Logger(ctx).Info().
		Bool("fresh", st.fresh).
		Bool("startFromLatest", s.config.StartFromLatest).
		Int("shardsInPosition", len(st.pos.Shards)).
		Int("shardsInStream", len(listing)).
		Msg("starting position")
	return nil
}

// subscribeShards starts the shards that can be read now.
func (s *Source) subscribeShards(ctx context.Context) error {
	// List again: the consumer registration can take a while, and shards may
	// have been created since Open resolved the position.
	listing, serverNow, err := s.listShardsWithTime(ctx)
	if err != nil {
		return fmt.Errorf("error retrieving kinesis shards: %w", err)
	}

	// The listeners use tomb.Go, so it is created here, before the first one.
	//
	// The keeper goroutine keeps the tomb alive until Teardown. Without it, a
	// listener that fails while Open is still starting the others (a resume
	// record that is gone fails on the first event) can end the last goroutine
	// of the tomb, and the next tomb.Go panics. The failure itself reaches the
	// pipeline through Read.
	s.tomb = &tomb.Tomb{}
	s.stopKeeper = make(chan struct{})
	s.mu.Lock()
	s.launched = true
	s.mu.Unlock()
	stop := s.stopKeeper
	s.tomb.Go(func() error {
		<-stop
		return nil
	})
	return s.startReady(ctx, listing, true, serverNow)
}

// startReady subscribes the shards of the listing that are not being read yet,
// are not drained and whose parents are drained. serverNow is the Kinesis
// service's time from the listing's response (nil when it had none).
func (s *Source) startReady(ctx context.Context, listing []types.Shard, initial bool, serverNow *time.Time) error {
	select {
	case <-s.tomb.Dying():
		return nil
	default:
	}

	s.mu.Lock()
	todo := s.readyShards(listing, s.started)
	for _, sh := range todo {
		s.started[*sh.ShardId] = true
	}
	s.mu.Unlock()

	exp := expiry{now: serverNow, retention: s.retention}
	for _, sh := range todo {
		id := *sh.ShardId
		if err := s.checkStart(sh, initial, exp); err != nil {
			return err
		}
		var openAt *time.Time
		if serverNow != nil && shardOpen(listing, id) {
			openAt = serverNow
		}
		if err := s.startShard(ctx, id, startFor(id, s.state, initial, s.config.StartFromLatest), openAt); err != nil {
			return err
		}
	}
	return nil
}

// readyShards returns the shards of the listing that are not in started, not
// drained, and whose parents are drained. The caller holds s.mu or owns the
// source alone (Open before the listeners start).
func (s *Source) readyShards(listing []types.Shard, started map[string]bool) []types.Shard {
	listed := make(map[string]bool, len(listing))
	for _, sh := range listing {
		listed[*sh.ShardId] = true
	}
	var ready []types.Shard
	for _, sh := range listing {
		id := *sh.ShardId
		if started[id] || s.drained[id] || !parentsDrained(sh, listed, s.drained) {
			continue
		}
		ready = append(ready, sh)
	}
	return ready
}

// checkStart fails when a shard that starts without progress (at TRIM_HORIZON
// or the start anchor, not on a first start) may have lost records to the
// stream's retention period (checkRetained). A shard that resumes at a record
// is verified by its listener, and one that resumes after a continuation
// number was checked by resolvePosition.
func (s *Source) checkStart(sh types.Shard, initial bool, exp expiry) error {
	id := *sh.ShardId
	if s.state.fresh && initial {
		// The first start: nothing was promised before it.
		return nil
	}
	start := startFor(id, s.state, initial, s.config.StartFromLatest)
	if start.Type != types.ShardIteratorTypeTrimHorizon && start.Type != types.ShardIteratorTypeAtTimestamp {
		return nil
	}
	since := retainedSince(sh, s.state.pos, s.parentVerifiedAt)
	return checkRetained(id, start, since, exp)
}

// parentVerifiedAt is the verified time of a parent shard: from this process
// when it drained the shard, or from the saved position.
func (s *Source) parentVerifiedAt(id string) *time.Time {
	s.mu.Lock()
	at, ok := s.drainedAt[id]
	s.mu.Unlock()
	if ok && at != nil {
		return at
	}
	return s.state.pos.Shards[id].VerifiedAt
}

// startShard subscribes to a shard and starts its listener. openAt is when the
// shard was listed open (see listenShard).
func (s *Source) startShard(ctx context.Context, shardID string, start types.StartingPosition, openAt *time.Time) error {
	shardClient, err := common.NewClient(ctx, s.httpClient, s.config.Config)
	if err != nil {
		return fmt.Errorf("failed to create client for shard %s: %w", shardID, err)
	}
	s.mu.Lock()
	s.shardClients[shardID] = shardClient
	s.mu.Unlock()

	logEvt := sdk.Logger(ctx).Info().Str("shardID", shardID).Str("type", string(start.Type))
	if start.SequenceNumber != nil {
		logEvt = logEvt.Str("sequenceNumber", *start.SequenceNumber)
	}

	subscriptionResponse, err := shardClient.SubscribeToShard(ctx, &kinesis.SubscribeToShardInput{
		ConsumerARN:      s.consumerARN,
		ShardId:          aws.String(shardID),
		StartingPosition: &start,
	})
	if err != nil {
		return fmt.Errorf("error creating stream subscription for shard %s: %w", shardID, subscribeError(shardID, start.SequenceNumber, err))
	}
	logEvt.Msg("subscribed to shard")

	stream := subscriptionResponse.GetStream()
	if stream == nil {
		return fmt.Errorf("subscription to shard %s has no event stream", shardID)
	}
	subAt, err := s.serverTime(subscriptionResponse.ResultMetadata)
	if err != nil {
		_ = stream.Close()
		return fmt.Errorf("subscription to shard %s: %w", shardID, err)
	}
	s.streamMap.Set(shardID, stream)
	s.mu.Lock()
	s.launched = true
	s.mu.Unlock()
	s.tomb.Go(func() error {
		return s.listenShard(ctx, shardID, stream, start, subAt, openAt)
	})
	return nil
}

// anchoredLatest replaces a LATEST start for a shard that has delivered
// nothing yet: LATEST now would skip what was written since the subscription
// started, so it anchors on the time the pipeline started, by AWS's clock (see
// startAnchor).
func (s *Source) anchoredLatest(shardID string) (types.StartingPosition, error) {
	if s.state.pos.ServerStartedAt == nil {
		// A LATEST start always records the anchor (resolvePosition), so
		// this is a bug; LATEST again could skip records.
		return types.StartingPosition{}, fmt.Errorf("shard %s started from LATEST without a start anchor", shardID)
	}
	return types.StartingPosition{
		Type:      types.ShardIteratorTypeAtTimestamp,
		Timestamp: aws.Time(s.state.pos.ServerStartedAt.Add(-anchorMargin)),
	}, nil
}

// resubscribeShard subscribes to a shard again at resume (see listenShard). It
// also returns when the subscription started, by AWS's clock (nil when the
// response had no Date header).
func (s *Source) resubscribeShard(
	ctx context.Context,
	shardID string,
	resume types.StartingPosition,
) (*kinesis.SubscribeToShardEventStream, *time.Time, error) {
	startingPosition := resume
	if startingPosition.Type == types.ShardIteratorTypeLatest {
		anchored, err := s.anchoredLatest(shardID)
		if err != nil {
			return nil, nil, err
		}
		startingPosition = anchored
	}

	s.mu.Lock()
	shardClient := s.shardClients[shardID]
	s.mu.Unlock()

	subscriptionResponse, err := shardClient.SubscribeToShard(ctx, &kinesis.SubscribeToShardInput{
		ConsumerARN:      s.consumerARN,
		ShardId:          aws.String(shardID),
		StartingPosition: &startingPosition,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("error creating stream subscription: %w", subscribeError(shardID, startingPosition.SequenceNumber, err))
	}

	stream := subscriptionResponse.GetStream()
	if stream == nil {
		return nil, nil, fmt.Errorf("subscription to shard %s has no event stream", shardID)
	}
	subAt, err := s.serverTime(subscriptionResponse.ResultMetadata)
	if err != nil {
		_ = stream.Close()
		return nil, nil, fmt.Errorf("subscription to shard %s: %w", shardID, err)
	}
	s.streamMap.Set(shardID, stream)
	sdk.Logger(ctx).Info().Str("shardID", shardID).Str("type", string(startingPosition.Type)).Msg("resubscribed to shard")
	return stream, subAt, nil
}

// serverTime is the Kinesis service's clock from a response's Date header, nil
// when it had none. The AWS SDK reads it for its own clock-skew correction.
//
// Every Date header the source uses goes through here: the start anchor and
// the retention checks (ListShards), the verifiedAt saved with a continuation
// number (ListShards before a subscription) and the renewal check
// (SubscribeToShard). So each is checked against the host clock, read when the
// response arrived, and a disagreement beyond anchorMargin fails with
// kinesis.clock_skew (checkClockSkew).
func (s *Source) serverTime(md middleware.Metadata) (*time.Time, error) {
	t, ok := awsmiddleware.GetServerTime(md)
	if !ok || t.IsZero() {
		// No Date header is not an error here: every caller treats a nil time
		// as "no AWS time" and fails closed or falls back on its own.
		return nil, nil //nolint:nilnil // nil time means no Date header, see above
	}
	t = t.UTC()
	if err := checkClockSkew(s.now(), t); err != nil {
		return nil, err
	}
	return &t, nil
}
