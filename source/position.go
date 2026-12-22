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
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Position format.
//
// Kinesis sequence numbers are only meaningful inside the shard that issued
// them, so a position has to say where every shard is. A position (version 1)
// is a JSON document:
//
//	{"version":1,"serverStartedAt":"...","shards":{
//	  "shardId-0":{"sequenceNumber":"4968...","verifiedAt":"..."},
//	  "shardId-1":{"continuationSequenceNumber":"4968...","verifiedAt":"..."},
//	  "shardId-2":{"done":true}}}
//
// "shards" maps a shard ID to the sequence number of the last record of that
// shard that the source handed to Read, or marks the shard as drained
// ("done": a closed shard whose records were all read). "serverStartedAt" is
// set only when the pipeline first started from LATEST; it anchors the shards
// that have no entry yet. "serverHorizonAt" is set only when the pipeline first
// started from the oldest record (startFromLatest false). Both are AWS's clock,
// not the Conduit host's (see startAnchor). Connector 0.3.0 wrote "startedAt"
// from the host clock instead; that value is not trusted and is ignored (see
// startFor).
//
// Connector 0.3.1 added, per shard, "continuationSequenceNumber" and
// "verifiedAt" (see shardPosition). They let a shard that has been idle for
// longer than the stream's retention period resume after a restart: its last
// record may have expired, and the continuation number from Kinesis says how
// far the shard was read without one. Connector 0.3.0 ignores both, and refuses
// (kinesis.position_invalid) an entry that has a continuation number and no
// sequence number.
//
// The position attached to a record is the state after that record in the order
// Read returned records (Source.Read is the only writer). The engine acks in
// order, so when it resumes from the position of record R, every record that
// Read returned up to and including R was delivered, and every shard resumes
// after its own last such record. A record returned after R is therefore read
// again (at-least-once) and never skipped, whichever shard it came from.
//
// Until version 0.3.0 a position was {"sequenceNumber":"...","shardId":"..."}
// (the record's own shard and sequence number). It cannot tell where the other
// shards are, see decodePosition.

// configPathStream is the configuration parameter that names the stream the
// position belongs to; every position error points at it.
const configPathStream = "streamName"

const positionVersion = 1

// downgradeGuard is written to every v0.3.0 position under the key
// "sequenceNumber", which 0.2.x reads as a string. A number cannot be decoded
// into a string, so 0.2.x fails to parse a 0.3.0 position on the client
// instead of sending an empty AFTER_SEQUENCE_NUMBER and relying on the service
// to reject it. 0.3.0 never reads the value back.
const downgradeGuard = 0

// Error codes. They are part of the connector's contract: pipelines and
// agents match on them.
const (
	// CodeLegacyPositionAmbiguous: the saved position was written by
	// connector version 0.2.x and the stream has more than one shard.
	CodeLegacyPositionAmbiguous = "kinesis.legacy_position_ambiguous"
	// CodeLegacyPositionShardMismatch: a 0.2.x position names a shard that the
	// stream does not have.
	CodeLegacyPositionShardMismatch = "kinesis.legacy_position_shard_mismatch"
	// CodePositionInvalid: the saved position is not a valid position.
	CodePositionInvalid = "kinesis.position_invalid"
	// CodePositionVersionUnsupported: the saved position has a version this
	// connector does not know.
	CodePositionVersionUnsupported = "kinesis.position_version_unsupported"
	// CodeShardMissing: the saved position has a shard that was not drained
	// and the stream no longer has it.
	CodeShardMissing = "kinesis.shard_missing"
	// CodePositionExpired: the point a shard resumes at may be past the
	// stream's retention period: Kinesis refused its sequence number, did not
	// deliver the resume record first, or the records a shard without a
	// record to resume at has to read may be older than the retention period.
	CodePositionExpired = "kinesis.position_expired"
	// CodePositionRegression: a record arrived that is not after the last
	// record of its shard.
	CodePositionRegression = "kinesis.position_regression"
	// CodeStartPositionLost: the pipeline has run before, nothing was
	// acknowledged, and startFromLatest would start at the tip again.
	CodeStartPositionLost = "kinesis.start_position_lost"
	// CodeServerTimeUnavailable: a first start from LATEST needs the time of
	// the Kinesis service to anchor the shards that have no record yet, or a
	// resume needs it to check a shard against the stream's retention period,
	// and the service response had no usable Date header.
	CodeServerTimeUnavailable = "kinesis.server_time_unavailable"
	// CodeClockSkew: the host clock and the Date header of a Kinesis response
	// differ by more than anchorMargin, in either direction. The start
	// anchor, the retention checks and the times saved with continuation
	// numbers rely on both being right within that margin.
	CodeClockSkew = "kinesis.clock_skew"
	// CodeConsumerNotFound: Kinesis does not know the enhanced fan-out
	// consumer the source registered (for instance, it was deregistered by
	// someone else while the pipeline ran).
	CodeConsumerNotFound = "kinesis.consumer_not_found"
	// CodeResourceNotFound: Kinesis does not know the stream or shard a
	// request named.
	CodeResourceNotFound = "kinesis.resource_not_found"
)

// PositionError is a user-facing error with a stable code, the configuration
// path involved and a suggested fix.
type PositionError struct {
	// Code is one of the Code* constants.
	Code string
	// ConfigPath is the configuration parameter the problem relates to.
	ConfigPath string
	// Detail says what is wrong.
	Detail string
	// Fix says what the operator can do about it.
	Fix string
	// Err is the underlying error, if any.
	Err error
}

func (e *PositionError) Error() string {
	return fmt.Sprintf("%s: %s (config path: %s). Fix: %s", e.Code, e.Detail, e.ConfigPath, e.Fix)
}

func (e *PositionError) Unwrap() error { return e.Err }

// resetFix is the recovery text shared by the errors that cannot be repaired
// from inside the connector. The way out depends on startFromLatest: Conduit
// calls LifecycleOnCreated only for a new connector, so a reset of the
// position alone leaves a startFromLatest=true source with no position and no
// first-run signal, which it refuses (kinesis.start_position_lost).
const resetFix = "discard the saved position and choose where to start. With startFromLatest=false: reset the source's " +
	"position (or recreate the pipeline); it re-reads the stream from the oldest retained record, and records already delivered " +
	"are delivered again. With startFromLatest=true a reset of the position alone fails with kinesis.start_position_lost: " +
	"either recreate the source connector, which then starts at the tip and does not read the records written while the " +
	"pipeline was stopped, or set startFromLatest=false and reset the position"

// legacyPosition is the version 0.2.x position. It is still the record key,
// which identifies a record by its shard and sequence number.
type legacyPosition struct {
	SequenceNumber string `json:"sequenceNumber"`
	ShardID        string `json:"shardId"`
}

// shardPosition is the progress of one shard.
type shardPosition struct {
	// SequenceNumber is the sequence number of the last record of the shard
	// that was returned by Read. Empty for a shard that never delivered a
	// record (done, or with only a continuation number).
	SequenceNumber string `json:"sequenceNumber,omitempty"`
	// Done is true when the shard is closed and all its records were read.
	Done bool `json:"done,omitempty"`
	// Continuation is the continuation sequence number of an event without
	// records that Kinesis sent while the subscription was caught up with the
	// shard (MillisBehindLatest 0), after the shard's last record reached
	// Read: every record of the shard up to it was returned by Read. A resume
	// starts AFTER it, when VerifiedAt shows that no record after it can have
	// expired (see resolvePosition). Empty when unknown. Added in 0.3.1.
	Continuation string `json:"continuationSequenceNumber,omitempty"`
	// VerifiedAt is a time, by the clock of Kinesis's Date response header,
	// at or before which no record of the shard after its continuation
	// number arrived, and no record of its child shards: the Date of the
	// ListShards response that showed the shard open before the subscription
	// that sent the continuation number (or that read the shard) started. It
	// is only ever compared with the Date header of a later response, never
	// with an arrival time AWS stamped on a record, so a steady error of that
	// clock cancels out. Nil when unknown. Added in 0.3.1.
	VerifiedAt *time.Time `json:"verifiedAt,omitempty"`
}

// position is the decoded version 1 position.
type position struct {
	// DowngradeGuard is always downgradeGuard; see there.
	DowngradeGuard int `json:"sequenceNumber"`

	Version int `json:"version"`
	// ServerStartedAt is when the pipeline first started from LATEST, by the
	// clock of the Kinesis service (see startAnchor). Nil otherwise.
	ServerStartedAt *time.Time `json:"serverStartedAt,omitempty"`
	// ServerHorizonAt is when the pipeline first started from the oldest
	// record (TRIM_HORIZON), by the clock of the Kinesis service. Nil
	// otherwise, or when the response had no Date header. Added in 0.3.1.
	ServerHorizonAt *time.Time               `json:"serverHorizonAt,omitempty"`
	Shards          map[string]shardPosition `json:"shards"`
}

func newPosition() position {
	return position{DowngradeGuard: downgradeGuard, Version: positionVersion, Shards: map[string]shardPosition{}}
}

// encode returns the wire form. encoding/json sorts map keys, so equal
// positions have equal bytes.
func (p position) encode() opencdc.Position {
	b, err := json.Marshal(p)
	if err != nil {
		// All fields are strings, bools, times and maps of those.
		panic("failed to marshal position: " + err.Error())
	}
	return opencdc.Position(b)
}

func (p position) clone() position {
	c := position{DowngradeGuard: downgradeGuard, Version: p.Version, Shards: make(map[string]shardPosition, len(p.Shards))}
	c.ServerStartedAt = copyTime(p.ServerStartedAt)
	c.ServerHorizonAt = copyTime(p.ServerHorizonAt)
	for k, v := range p.Shards {
		v.VerifiedAt = copyTime(v.VerifiedAt)
		c.Shards[k] = v
	}
	return c
}

func copyTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}

// laterOf returns the later of two times; nil counts as unknown.
func laterOf(a, b *time.Time) *time.Time {
	switch {
	case a == nil:
		return copyTime(b)
	case b == nil || !b.After(*a):
		return copyTime(a)
	default:
		return copyTime(b)
	}
}

// decoded is the result of decodePosition: either a version 1 position or a
// legacy one.
type decoded struct {
	pos    position
	legacy *legacyPosition
}

func invalidPosition(detail string, err error) error {
	return &PositionError{
		Code:       CodePositionInvalid,
		ConfigPath: configPathStream,
		Detail:     detail,
		Fix:        resetFix,
		Err:        err,
	}
}

// decodePosition parses a saved position. It never guesses: anything it cannot
// read with certainty is an error.
func decodePosition(raw opencdc.Position) (decoded, error) {
	var w struct {
		Version         *int                     `json:"version"`
		ServerStartedAt *time.Time               `json:"serverStartedAt"`
		ServerHorizonAt *time.Time               `json:"serverHorizonAt"`
		Shards          map[string]shardPosition `json:"shards"`
		SequenceNumber  json.RawMessage          `json:"sequenceNumber"`
		ShardID         string                   `json:"shardId"`
	}
	if err := json.Unmarshal(raw, &w); err != nil {
		return decoded{}, invalidPosition("the saved position is not valid JSON", err)
	}

	if w.Version == nil {
		var legacySeq string
		if err := json.Unmarshal(w.SequenceNumber, &legacySeq); err == nil && legacySeq != "" && w.ShardID != "" && w.Shards == nil {
			return decoded{legacy: &legacyPosition{SequenceNumber: legacySeq, ShardID: w.ShardID}}, nil
		}
		return decoded{}, invalidPosition("the saved position has no version and is not a 0.2.x position", nil)
	}
	if *w.Version != positionVersion {
		return decoded{}, &PositionError{
			Code:       CodePositionVersionUnsupported,
			ConfigPath: configPathStream,
			Detail:     fmt.Sprintf("the saved position has version %d, this connector reads version %d", *w.Version, positionVersion),
			Fix:        "run a connector version that understands this position (it was written by a newer version); " + "downgrading needs the recovery steps in the release notes: " + resetFix,
		}
	}

	// A "startedAt" written by connector 0.3.0 is dropped here on purpose: it
	// came from the host clock, which can be ahead of AWS, and anchoring on it
	// could skip records. Without an anchor the shards that have no entry start
	// at TRIM_HORIZON (startFor): records written before the pipeline started
	// can be read, none is skipped.
	p := position{
		DowngradeGuard:  downgradeGuard,
		Version:         positionVersion,
		ServerStartedAt: w.ServerStartedAt,
		ServerHorizonAt: w.ServerHorizonAt,
		Shards:          w.Shards,
	}
	if p.Shards == nil {
		p.Shards = map[string]shardPosition{}
	}
	for id, sp := range p.Shards {
		if id == "" {
			return decoded{}, invalidPosition("the saved position has a shard with an empty ID", nil)
		}
		if !sp.Done && sp.SequenceNumber == "" && sp.Continuation == "" {
			return decoded{}, invalidPosition(fmt.Sprintf("shard %s has neither a sequence number nor done=true", id), nil)
		}
		if sp.SequenceNumber != "" {
			if _, err := parseSequenceNumber(sp.SequenceNumber); err != nil {
				return decoded{}, invalidPosition(fmt.Sprintf("shard %s has an invalid sequence number", id), err)
			}
		}
		if sp.Continuation != "" {
			if _, err := parseSequenceNumber(sp.Continuation); err != nil {
				return decoded{}, invalidPosition(fmt.Sprintf("shard %s has an invalid continuation sequence number", id), err)
			}
			if sp.VerifiedAt == nil {
				return decoded{}, invalidPosition(fmt.Sprintf("shard %s has a continuation sequence number without verifiedAt", id), nil)
			}
		}
	}
	return decoded{pos: p}, nil
}

func parseSequenceNumber(s string) (*big.Int, error) {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok || n.Sign() < 0 {
		return nil, fmt.Errorf("sequence number %q is not a non-negative decimal integer", s)
	}
	return n, nil
}

// tracker builds the positions of the records Read returns. It is owned by
// Read (the SDK never calls Read concurrently), so it takes no lock.
type tracker struct {
	pos position
}

func newTracker(p position) *tracker {
	return &tracker{pos: p.clone()}
}

// advance records that Read returned the record with sequence number seq of
// shard, which arrived at arrival (nil when unknown). Invariant: positions are
// monotonic per shard, so a record that is not after the shard's last one is
// refused instead of moving the position back.
func (t *tracker) advance(shard, seq string) error {
	cur := t.pos.Shards[shard]
	if cur.Done {
		return &PositionError{
			Code:       CodePositionRegression,
			ConfigPath: configPathStream,
			Detail:     fmt.Sprintf("shard %s delivered a record after it was marked drained", shard),
			Fix:        resetFix,
		}
	}
	if cur.SequenceNumber != "" {
		prev, err := parseSequenceNumber(cur.SequenceNumber)
		if err != nil {
			return invalidPosition("the tracked sequence number is invalid", err)
		}
		next, err := parseSequenceNumber(seq)
		if err != nil {
			return invalidPosition(fmt.Sprintf("shard %s delivered an invalid sequence number", shard), err)
		}
		if next.Cmp(prev) <= 0 {
			return &PositionError{
				Code:       CodePositionRegression,
				ConfigPath: configPathStream,
				Detail:     fmt.Sprintf("shard %s delivered sequence number %s after %s", shard, seq, cur.SequenceNumber),
				Fix:        resetFix,
			}
		}
	} else if _, err := parseSequenceNumber(seq); err != nil {
		return invalidPosition(fmt.Sprintf("shard %s delivered an invalid sequence number", shard), err)
	}
	if cur.Continuation != "" {
		// Every record up to the continuation number was delivered, so a
		// record at or before it breaks what the number promised: resuming
		// after it would have skipped this record.
		c, _ := parseSequenceNumber(cur.Continuation) // decodePosition and continueAt parsed it
		// guard: record-after-continuation tests=TestTracker
		if next, err := parseSequenceNumber(seq); err != nil || next.Cmp(c) <= 0 {
			return &PositionError{
				Code:       CodePositionRegression,
				ConfigPath: configPathStream,
				Detail:     fmt.Sprintf("shard %s delivered sequence number %s, not after its continuation sequence number %s", shard, seq, cur.Continuation),
				Fix:        resetFix,
			}
		}
	}
	// A record after the continuation number replaces it: the shard resumes
	// at this record now.
	//
	// Invariant 3: VerifiedAt is compared with the Date header of a later
	// response (keptSince), so it holds only times from that clock (openAt).
	// The record's arrival time is stamped by AWS's own clock; with a Date
	// header that is steadily behind, a later continuation number would
	// inherit it and pass the retention check after its records expired. The
	// record keeps the shard's Date-header time, which still bounds its child
	// shards.
	// guard: verified-at-date-frame tests=TestListenShard_ContinuationVerifiedAtDateFrame|TestTracker
	t.pos.Shards[shard] = shardPosition{SequenceNumber: seq, VerifiedAt: cur.VerifiedAt}
	return nil
}

// continueAt records that every record of shard up to the continuation
// sequence number cont was returned by Read, as of a subscription that started
// at the AWS time at (see shardPosition). A continuation number that is not
// ahead of what the shard already has is ignored, so the resume point never
// moves back (invariant 2).
func (t *tracker) continueAt(shard, cont string, at time.Time) {
	cur := t.pos.Shards[shard]
	if cur.Done {
		return
	}
	c, err := parseSequenceNumber(cont)
	if err != nil || c.Sign() <= 0 {
		return
	}
	for _, have := range []string{cur.SequenceNumber, cur.Continuation} {
		if have == "" {
			continue
		}
		if h, err := parseSequenceNumber(have); err != nil || c.Cmp(h) < 0 {
			return
		}
	}
	cur.Continuation = cont
	cur.VerifiedAt = laterOf(cur.VerifiedAt, &at)
	t.pos.Shards[shard] = cur
}

// markDone records that shard was closed and drained. at is the shard's
// verified time (see shardPosition), which its child shards inherit; nil when
// unknown.
func (t *tracker) markDone(shard string, at *time.Time) {
	cur := t.pos.Shards[shard]
	cur.Done = true
	cur.Continuation = ""
	cur.VerifiedAt = laterOf(cur.VerifiedAt, at)
	t.pos.Shards[shard] = cur
}

func (t *tracker) encode() opencdc.Position { return t.pos.encode() }

// resumeState is what the source continues from.
type resumeState struct {
	// pos is the position to continue from: migrated if it was a legacy
	// position, without the drained shards the stream no longer lists.
	pos position
	// fresh is true when there was no saved position.
	fresh bool
	// afterContinuation is the set of shards that resume AFTER their saved
	// continuation number: its verifiedAt is recent enough that no record
	// after it can have expired (resolvePosition).
	afterContinuation map[string]bool
}

// expiry is what the retention checks need: the time of the Kinesis service
// and the stream's retention period.
type expiry struct {
	// now is the Kinesis service's clock (the Date header of a response); nil
	// when the response had none.
	now *time.Time
	// retention is the stream's retention period (DescribeStream).
	retention time.Duration
}

// expiryMargin is how much newer than the stream's trim horizon (now minus the
// retention period) a verified time must be before a resume relies on it. It
// covers the skew between AWS hosts, the Date header's one-second resolution,
// a trim horizon that moves while the source starts, and a Date header whose
// error changes between saving a verified time and checking it: the
// clock-skew check holds each Date header within anchorMargin of the host
// clock, so with a host clock whose error does not change, the Date error can
// change by at most twice anchorMargin, which this margin covers. Stopping
// early is acceptable, a skipped record is not.
const expiryMargin = 2 * anchorMargin

// keptSince returns the arrival time from which the stream is known to still
// hold every record: the service's time minus the retention period, plus
// expiryMargin. Without the service's time there is no such time that is known
// not to be too early, so it fails closed.
func (e expiry) keptSince() (time.Time, error) {
	if e.now == nil || e.now.IsZero() {
		return time.Time{}, &PositionError{
			Code:       CodeServerTimeUnavailable,
			ConfigPath: configPathStream,
			Detail: "the Kinesis response had no usable Date header, so whether the records a shard resumes at are still within " +
				"the stream's retention period cannot be checked against AWS's clock",
			Fix: "check that nothing between Conduit and the Kinesis endpoint (proxy, aws.url) strips the Date response header; " + resetFix,
		}
	}
	return e.now.Add(-e.retention).Add(expiryMargin), nil
}

// positionFormatSince is a time before which no position of this format can
// have been written: the first commit of connector 0.3.0's format was authored
// on 2026-12-21 at 14:46 UTC (conduit-connector-kinesis#658). A pipeline that
// saved such a position started no earlier, so it is a lower bound for the
// records a shard without progress has to read when the position carries no
// time of its own (positions written by 0.3.0).
var positionFormatSince = time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)

// resolvePosition turns the saved position and the stream's shard listing
// into the state to start from, or into an error that stops the pipeline.
//
// There is no case in which an unreadable or unverifiable position is
// replaced by LATEST or TRIM_HORIZON: that could skip or silently re-read
// records.
//
// hostNow is the Conduit host's clock and exp the Kinesis service's clock (nil
// when the response had no usable Date header) and the stream's retention
// period; see startAnchor and keptSince.
func resolvePosition(listing []types.Shard, raw opencdc.Position, startFromLatest, firstRun bool, hostNow time.Time, exp expiry) (resumeState, error) {
	if len(raw) == 0 {
		return freshPosition(startFromLatest, firstRun, hostNow, exp)
	}

	d, err := decodePosition(raw)
	if err != nil {
		return resumeState{}, err
	}

	ids := make(map[string]bool, len(listing))
	for _, sh := range listing {
		ids[*sh.ShardId] = true
	}

	if d.legacy != nil {
		return migrateLegacy(*d.legacy, listing)
	}

	p := d.pos.clone()
	var missing []string
	for id, sp := range p.Shards {
		if ids[id] {
			continue
		}
		if sp.Done {
			// A drained shard that aged out of the stream: nothing is left to
			// read there, and keeping it would grow the position forever.
			delete(p.Shards, id)
			continue
		}
		missing = append(missing, id)
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return resumeState{}, &PositionError{
			Code:       CodeShardMissing,
			ConfigPath: configPathStream,
			Detail: fmt.Sprintf("the saved position has progress for shard(s) %s that the stream no longer has, "+
				"and they were not fully read; their remaining records may have expired", strings.Join(missing, ", ")),
			Fix: "check that streamName points to the stream the pipeline was reading, and that the pipeline was not stopped for longer than the stream's retention period; " + resetFix,
		}
	}

	st := resumeState{pos: p, afterContinuation: map[string]bool{}}
	ids = make(map[string]bool, len(p.Shards))
	for id := range p.Shards {
		ids[id] = true
	}
	for _, id := range sortedKeys(ids) {
		sp := p.Shards[id]
		if sp.Done || sp.Continuation == "" {
			continue
		}
		after, err := continuationKept(id, sp, exp)
		if err != nil {
			return resumeState{}, err
		}
		st.afterContinuation[id] = after
	}
	return st, nil
}

// freshPosition is the state of a start without a saved position.
func freshPosition(startFromLatest, firstRun bool, hostNow time.Time, exp expiry) (resumeState, error) {
	// Invariant 3: no saved position on a pipeline that has run before
	// means nothing was acknowledged (Conduit stores a position only
	// when it acks), so where the first run started is unknown. LATEST
	// would skip the records read and not acknowledged, and the ones
	// written while the pipeline was down. Fail closed.
	if startFromLatest && !firstRun {
		return resumeState{}, &PositionError{
			Code:       CodeStartPositionLost,
			ConfigPath: "startFromLatest",
			Detail: "the pipeline has run before but no record was acknowledged, so there is no saved position " +
				"and the point it started from is unknown; starting at the tip again could skip records",
			Fix: "set startFromLatest to false to re-read the stream from the oldest retained record " +
				"(records already delivered are delivered again), or recreate the source connector to start at the tip " +
				"and accept that records written since it first started are not read",
		}
	}
	p := newPosition()
	if startFromLatest {
		at, err := startAnchor(hostNow, exp.now)
		if err != nil {
			return resumeState{}, err
		}
		p.ServerStartedAt = &at
	} else if exp.now != nil && !exp.now.IsZero() {
		// The time the shards without progress are checked against on a
		// restart (checkRetained). Without the service's time there is
		// none, and positionFormatSince is used instead.
		at := exp.now.UTC()
		if hostNow.Before(at) {
			at = hostNow.UTC()
		}
		p.ServerHorizonAt = &at
	}
	return resumeState{pos: p, fresh: true}, nil
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// continuationKept decides how a shard with a saved continuation number
// resumes: after it (true) when no record after it can have expired, or AT its
// last record (false), which the listener verifies like any resume at a record.
//
// Invariant 3: a continuation number has no record to verify a resume with.
// Every record after it arrived at or after its verifiedAt (see
// shardPosition), so while verifiedAt is within the stream's retention period
// none of them has expired. When it is not, and the shard has no record to
// fall back to, there is nothing that shows continuity: fail closed.
func continuationKept(shardID string, sp shardPosition, exp expiry) (bool, error) {
	since, err := exp.keptSince()
	// guard: continuation-within-retention tests=TestContinuationKept|TestResolvePosition
	if err != nil || sp.VerifiedAt.Before(since) {
		if sp.SequenceNumber != "" {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return false, &PositionError{
			Code:       CodePositionExpired,
			ConfigPath: configPathStream,
			Detail: fmt.Sprintf("shard %s resumes after continuation sequence number %s, verified at %s, which is older than what the "+
				"stream still holds (records that arrived since about %s, from its retention period of %s); records written after it may have "+
				"expired before they were read", shardID, sp.Continuation, sp.VerifiedAt.UTC().Format(time.RFC3339),
				since.Add(-expiryMargin).UTC().Format(time.RFC3339), exp.retention),
			Fix: "this happens when the pipeline was stopped, or read no record from any shard, for longer than the stream's retention period; " + resetFix,
		}
	}
	return true, nil
}

// retainedSince is the earliest arrival time of a record that a shard without
// progress (no sequence number, no continuation number) has to read.
//
//   - A child shard has no record older than the last one of its parents, so
//     the latest verified time of its parents (parentAt, nil when unknown) is
//     a lower bound.
//   - Otherwise it is the time the pipeline first started: the records a
//     shard had then that are about to expire are not waited for, the same as
//     during a run (see the README). That is serverHorizonAt or the start
//     anchor, and positionFormatSince for a position that has neither (written
//     by 0.3.0, or without a Date header): no pipeline with this position
//     format started before it.
//   - A pipeline that started from LATEST does not read records from before
//     its start anchor, whichever shard they are on.
func retainedSince(sh types.Shard, pos position, parentAt func(string) *time.Time) time.Time {
	var since *time.Time
	for _, parent := range []*string{sh.ParentShardId, sh.AdjacentParentShardId} {
		if parent != nil {
			since = laterOf(since, parentAt(*parent))
		}
	}
	var anchor *time.Time
	if pos.ServerStartedAt != nil {
		anchor = aws.Time(pos.ServerStartedAt.Add(-anchorMargin))
	}
	if since == nil {
		since = laterOf(pos.ServerHorizonAt, anchor)
	}
	if since == nil {
		since = &positionFormatSince
	}
	return *laterOf(since, anchor)
}

// checkRetained fails when a shard without progress starts at TRIM_HORIZON or
// at the start anchor (start) and records it has to read (since, see
// retainedSince) can have expired.
//
// Invariant 3: the subscription starts at the oldest record the stream still
// has or at a time; neither shows that nothing expired before it. Only the
// stream's retention period does: when since is within it, every record the
// shard has to read is still there. Otherwise fail closed.
func checkRetained(shardID string, start types.StartingPosition, since time.Time, exp expiry) error {
	kept, err := exp.keptSince()
	if err != nil {
		return err
	}
	// Invariant 3: positionFormatSince is a time by AWS's real clock and kept
	// is by the Date header's; with a Date header that is behind, comparing
	// them would pass after records expired. A position with no Date-header
	// time of its own cannot be checked, so it fails closed.
	// guard: no-cross-clock-floor tests=TestUpgradeFromV030Position|TestClockResidual
	if since.Equal(positionFormatSince) {
		return retentionError(shardID, start, since, kept, exp)
	}
	// guard: unread-shard-within-retention tests=TestCheckRetained|TestSource_RestartPastRetentionFailsClosed
	if since.Before(kept) {
		return retentionError(shardID, start, since, kept, exp)
	}
	return nil
}

func retentionError(shardID string, start types.StartingPosition, since, kept time.Time, exp expiry) error {
	if since.Equal(positionFormatSince) {
		// No AWS time in the position: it was written by connector 0.3.0
		// (or by a first start that got no Date header). The pipeline may
		// have run without a stop; what is missing is a time to check with.
		return &PositionError{
			Code:       CodePositionExpired,
			ConfigPath: configPathStream,
			Detail: fmt.Sprintf("shard %s has no progress in the saved position and starts at %s; the position carries no AWS "+
				"time (it was written by connector 0.3.0, or on a first start whose response had no Date header), so the only known "+
				"bound on the records it has to read is %s, when this position format was introduced, and the stream only keeps "+
				"records that arrived since about %s (retention period %s); whether some expired before they were read cannot be "+
				"shown", shardID, describeStart(start), since.UTC().Format(time.RFC3339),
				kept.Add(-expiryMargin).UTC().Format(time.RFC3339), exp.retention),
			Fix: "this does not mean the pipeline was stopped; a position saved by this version carries the time, so it does not " +
				"recur after the reset: " + resetFix,
		}
	}
	return &PositionError{
		Code:       CodePositionExpired,
		ConfigPath: configPathStream,
		Detail: fmt.Sprintf("shard %s has no progress in the saved position and starts at %s; it has to read the records that "+
			"arrived since %s, but the stream only keeps records that arrived since about %s (retention period %s), so some may "+
			"have expired before they were read", shardID, describeStart(start), since.UTC().Format(time.RFC3339),
			kept.Add(-expiryMargin).UTC().Format(time.RFC3339), exp.retention),
		Fix: "this happens when the pipeline was stopped for longer than the stream's retention period; " + resetFix,
	}
}

// renewalFromContinuation decides where a listener renews a subscription
// whose resume point is a continuation number (resume, AFTER it), verified at
// contAt by AWS's clock. A continuation number has no record to verify a
// subscription with, so its age is the only proof that nothing after it
// expired: it is used while contAt is within the retention period of now (the
// Date of a ListShards response), with expiryMargin to spare. Otherwise the
// renewal falls back AT the last record handed to the buffer (last), which the
// subscription verifies, and without one it fails closed.
//
// Invariant 3: a listener that was blocked for longer than the retention
// period (a stalled Read) cannot renew after an expired continuation number,
// which Kinesis would serve from its oldest record without an error.
func renewalFromContinuation(shardID string, resume types.StartingPosition, contAt *time.Time, last *big.Int, now *time.Time, retention time.Duration) (types.StartingPosition, error) {
	exp := expiry{now: now, retention: retention}
	kept, err := exp.keptSince()
	// guard: renew-continuation-within-retention tests=TestRenewalFromContinuation|TestListenShard_StalledRenewalFromContinuation
	if err == nil && contAt != nil && !contAt.Before(kept) {
		return resume, nil
	}
	if last != nil {
		return atRecord(last.String()), nil
	}
	if err != nil {
		return types.StartingPosition{}, err
	}
	verified := "an unknown time"
	if contAt != nil {
		verified = contAt.UTC().Format(time.RFC3339)
	}
	return types.StartingPosition{}, &PositionError{
		Code:       CodePositionExpired,
		ConfigPath: configPathStream,
		Detail: fmt.Sprintf("shard %s renews after continuation sequence number %s, verified at %s, which is older than what the "+
			"stream still holds (records that arrived since about %s, retention period %s), and it has no record to resume at; "+
			"records written after it may have expired before they were read", shardID, aws.ToString(resume.SequenceNumber),
			verified, kept.Add(-expiryMargin).UTC().Format(time.RFC3339), retention),
		Fix: "this happens when the destination stopped acknowledging records, so the source could not hand on what it read, " +
			"for longer than the stream's retention period; " + resetFix,
	}
}

func describeStart(p types.StartingPosition) string {
	if p.Timestamp != nil {
		return fmt.Sprintf("%s %s", p.Type, p.Timestamp.UTC().Format(time.RFC3339))
	}
	return string(p.Type)
}

// migrateLegacy converts a 0.2.x position. It is only unambiguous when the
// stream has exactly one shard: the 0.2.x position is the sequence number of
// one record of one shard, and it says nothing about where the other shards
// were. Connector 0.2.x applied that number to every shard, which is the bug
// this format fixes.
func migrateLegacy(l legacyPosition, listing []types.Shard) (resumeState, error) {
	if len(listing) != 1 {
		return resumeState{}, &PositionError{
			Code:       CodeLegacyPositionAmbiguous,
			ConfigPath: configPathStream,
			Detail: fmt.Sprintf("the saved position was written by connector 0.2.x, which kept one sequence number for the whole stream; "+
				"the stream has %d shards, so the position of each shard is unknown and guessing could skip or repeat records", len(listing)),
			Fix: resetFix,
		}
	}
	if only := *listing[0].ShardId; only != l.ShardID {
		return resumeState{}, &PositionError{
			Code:       CodeLegacyPositionShardMismatch,
			ConfigPath: configPathStream,
			Detail:     fmt.Sprintf("the saved 0.2.x position is for shard %s but the stream has shard %s", l.ShardID, only),
			Fix:        "check that streamName points to the stream the pipeline was reading; " + resetFix,
		}
	}
	if _, err := parseSequenceNumber(l.SequenceNumber); err != nil {
		return resumeState{}, invalidPosition("the saved 0.2.x position has an invalid sequence number", err)
	}
	p := newPosition()
	p.Shards[l.ShardID] = shardPosition{SequenceNumber: l.SequenceNumber}
	return resumeState{pos: p}, nil
}

// anchorMargin is subtracted from the start anchor. The anchor is already the
// Kinesis service's clock (startAnchor); the margin covers the skew between the
// AWS host that answered the request and the one that stamps
// ApproximateArrivalTimestamp, and the Date header's one-second resolution.
// That the two agree within it is not verified against AWS, so it is wide: it
// costs at most 5 minutes of records read again on a restart of a pipeline
// that started from LATEST. A duplicate is acceptable, a skipped record is not.
const anchorMargin = 5 * time.Minute

// startAnchor returns the instant a first start from LATEST is anchored on: the
// earlier of the host clock and the Kinesis service's clock (the Date header of
// a response received before any shard was subscribed).
//
// AT_TIMESTAMP compares the anchor with ApproximateArrivalTimestamp, which AWS
// stamps with its own clock. Connector 0.3.0 used the host clock alone, so a
// host running more than the margin ahead of AWS skipped the records written
// in between. The earlier of the two clocks skips nothing as long as either
// one is right; a clock that is behind only re-reads records.
//
// Invariant 3 (no record skipped): without the service's time there is no
// anchor that is known not to be late, so the start fails closed.
func startAnchor(hostNow time.Time, serverNow *time.Time) (time.Time, error) {
	if serverNow == nil || serverNow.IsZero() {
		return time.Time{}, &PositionError{
			Code:       CodeServerTimeUnavailable,
			ConfigPath: "startFromLatest",
			Detail: "the Kinesis response had no usable Date header, so the time the pipeline starts at cannot be taken from AWS's clock; " +
				"the host clock alone could be ahead of AWS and skip records",
			Fix: "check that nothing between Conduit and the Kinesis endpoint (proxy, aws.url) strips the Date response header, " +
				"or set startFromLatest to false to read the stream from the oldest retained record",
		}
	}
	// guard: start-anchor-server-time tests=TestStartAnchor
	if serverNow.Before(hostNow) {
		return serverNow.UTC(), nil
	}
	return hostNow.UTC(), nil
}

// checkClockSkew fails when the host clock (hostNow, read when the response
// arrived) and the Date header of a Kinesis response (serverNow) differ by more
// than anchorMargin, in either direction.
//
// Invariant 3: the start anchor is the earlier of the two clocks minus
// anchorMargin, and the retention checks and the verifiedAt saved with a
// continuation number take AWS's time from the Date header. A wrong Date
// header (a proxy that rewrites it) together with a host clock ahead by the
// same amount makes the anchor late and skips records; a Date header that is
// ahead makes verifiedAt late and lets an expired continuation number pass the
// retention check. Neither can be told from a correct clock by itself, but
// when the two clocks disagree beyond the margin at least one is wrong, and
// which one cannot be known: fail closed. The retention checks compare only
// Date-header times with Date-header times, so a steady Date error cancels
// (see shardPosition.VerifiedAt), and expiryMargin covers a Date error that
// changes by up to twice anchorMargin. What remains (TestClockResidual): both
// clocks more than the margin ahead of AWS at a first start make the start
// anchor late (Kinesis compares it with arrival times); and a Date error that
// falls by more than expiryMargin between saving a time and checking it, which
// needs the host clock's error to fall too, lets a retention check pass after
// an expiry.
func checkClockSkew(hostNow, serverNow time.Time) error {
	diff := hostNow.Sub(serverNow)
	// guard: clock-skew tests=TestCheckClockSkew|TestListShardsWithTime_ClockSkew|TestResubscribeShard_SubscribeDateSkew|TestSource_ClockSkewFailsClosed
	if diff > anchorMargin || diff < -anchorMargin {
		ahead := "the host clock is ahead of the Date header"
		if diff < 0 {
			ahead = "the Date header is ahead of the host clock"
			diff = -diff
		}
		return &PositionError{
			Code:       CodeClockSkew,
			ConfigPath: "aws.url",
			Detail: fmt.Sprintf("the host clock reads %s and the Date header of the Kinesis response reads %s; %s by %s, more than "+
				"the %s this source tolerates. The time the pipeline starts at, the retention checks and the times saved with "+
				"continuation numbers rely on both clocks, and with one of them wrong records could be skipped",
				hostNow.UTC().Format(time.RFC3339), serverNow.UTC().Format(time.RFC3339), ahead, diff.Round(time.Second), anchorMargin),
			Fix: "synchronize the Conduit host's clock with NTP, or, if the host clock is right, fix the proxy between Conduit and " +
				"the Kinesis endpoint (aws.url) that rewrites the Date response header; then restart the pipeline. The saved " +
				"position is unchanged and does not need a reset",
		}
	}
	return nil
}

// startFor returns where a shard subscription starts.
//
//   - A shard with a continuation number that is within the stream's
//     retention period resumes AFTER it (resolvePosition, continuationKept).
//   - A shard with progress resumes AT its last sequence number, so the record
//     the saved position ends on is delivered again first. That record is the
//     proof that nothing between it and the next one expired (verifyResume);
//     AFTER_SEQUENCE_NUMBER would leave no way to tell a clamped start from a
//     continuous one.
//   - A shard without progress starts at the oldest record (TRIM_HORIZON), or at
//     the time the pipeline started when it started from LATEST; checkRetained
//     decides whether that is still safe. Never at LATEST
//     later on: the shard may have received records since, and LATEST would skip
//     them. A duplicate is acceptable, a skipped record is not.
//   - On a first start the initial shards honor startFromLatest.
func startFor(shardID string, st resumeState, initial, startFromLatest bool) types.StartingPosition {
	sp, ok := st.pos.Shards[shardID]
	// guard: resume-after-saved-continuation tests=TestStartFor|TestResolvePosition|TestSource_RestartAfterIdleShard
	if ok && sp.Continuation != "" && st.afterContinuation[shardID] {
		cont := sp.Continuation
		return types.StartingPosition{
			Type:           types.ShardIteratorTypeAfterSequenceNumber,
			SequenceNumber: &cont,
		}
	}
	if ok && sp.SequenceNumber != "" {
		seq := sp.SequenceNumber
		// guard: resume-at-saved-record tests=TestStartFor|TestSource_ResumeDetectsClampedSequenceNumber
		return types.StartingPosition{
			Type:           types.ShardIteratorTypeAtSequenceNumber,
			SequenceNumber: &seq,
		}
	}
	if st.fresh && initial {
		if startFromLatest {
			return types.StartingPosition{Type: types.ShardIteratorTypeLatest}
		}
		return types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}
	}
	if st.pos.ServerStartedAt != nil {
		at := st.pos.ServerStartedAt.Add(-anchorMargin)
		return types.StartingPosition{Type: types.ShardIteratorTypeAtTimestamp, Timestamp: &at}
	}
	return types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}
}

// parentsDrained reports whether every parent of the shard is finished: marked
// done, or no longer listed (aged out of the stream). A child shard is read only
// after that, so the records of a key stay in order across a split or a merge.
func parentsDrained(sh types.Shard, listed map[string]bool, drained map[string]bool) bool {
	for _, parent := range []*string{sh.ParentShardId, sh.AdjacentParentShardId} {
		if parent == nil {
			continue
		}
		if listed[*parent] && !drained[*parent] {
			return false
		}
	}
	return true
}

// subscribeError gives an error from Kinesis for a subscription or shard
// iterator that starts at the sequence number seq (nil for other starts) a
// code. Only a refused sequence number is kinesis.position_expired: a missing
// consumer, stream or shard has another remedy than a position reset.
func subscribeError(shardID string, seq *string, err error) error {
	var invalid *types.InvalidArgumentException
	var notFound *types.ResourceNotFoundException
	switch {
	case errors.As(err, &invalid) && seq != nil:
		return expiredError(shardID, *seq, err)
	case errors.As(err, &notFound):
		msg := strings.ToLower(aws.ToString(notFound.Message))
		switch {
		case seq != nil && strings.Contains(msg, "sequence"):
			return expiredError(shardID, *seq, err)
		case strings.Contains(msg, "consumer"):
			return &PositionError{
				Code:       CodeConsumerNotFound,
				ConfigPath: configPathStream,
				Detail:     fmt.Sprintf("Kinesis does not know the enhanced fan-out consumer this source registered (shard %s)", shardID),
				Fix: "restart the pipeline: the source registers a new consumer and resumes from its saved position. " +
					"Check that nothing else deregisters consumers named conduit-connector-kinesis-source-*",
				Err: err,
			}
		default:
			return &PositionError{
				Code:       CodeResourceNotFound,
				ConfigPath: configPathStream,
				Detail:     fmt.Sprintf("Kinesis does not know the stream or shard %s", shardID),
				Fix:        "check that streamName points to an existing stream and that it was not deleted or recreated",
				Err:        err,
			}
		}
	}
	return err
}

// expiredError is the error for a sequence number that Kinesis refused.
func expiredError(shardID, seq string, err error) error {
	return &PositionError{
		Code:       CodePositionExpired,
		ConfigPath: configPathStream,
		Detail: fmt.Sprintf("Kinesis refused the saved sequence number %s of shard %s; it is probably older than the stream's retention period, "+
			"or from another stream", seq, shardID),
		Fix: "check that streamName points to the stream the pipeline was reading; " + resetFix,
		Err: err,
	}
}

// resumeGapError is the error for a subscription that started AT a record's
// sequence number and did not deliver that record first. Kinesis no longer has
// it: it expired, and records after it may have expired too. Whether Kinesis
// rejects such a start or serves from the oldest record it still has is not
// relied on.
func resumeGapError(shardID, want, got string) error {
	detail := fmt.Sprintf("shard %s: the subscription that resumes at sequence number %s did not deliver that record first", shardID, want)
	if got != "" {
		detail += fmt.Sprintf(" (it delivered %s)", got)
	} else {
		detail += " (the shard ended without it)"
	}
	return &PositionError{
		Code:       CodePositionExpired,
		ConfigPath: configPathStream,
		Detail: detail + "; the record is no longer in the stream, probably older than the stream's retention period, " +
			"so records written after it may have expired before they were read and continuity cannot be shown",
		Fix: "check that streamName points to the stream the pipeline was reading; if the pipeline read no record from any shard " +
			"for longer than the retention period before it stopped, this also happens without a loss; " + resetFix,
	}
}

// verifyResume checks the first record (sequence number got) a subscription
// delivered when it started AT the sequence number want.
//
// Invariant 3 (at-least-once): records are read past a resume point only when
// the record at the resume point is still in the shard. Kinesis trims the
// oldest records first, so a delivered record at or before want shows that want
// and every record after it are still there and nothing was skipped. A record
// before want is accepted because localstack sometimes starts one record early;
// it was delivered already and the listener drops it.
func verifyResume(shardID, want, got string) error {
	w, err := parseSequenceNumber(want)
	if err != nil {
		return invalidPosition(fmt.Sprintf("shard %s: invalid resume sequence number", shardID), err)
	}
	g, err := parseSequenceNumber(got)
	// guard: resume-record-continuity tests=TestListenShard_ResumeRecord|TestSource_ResumeDetectsClampedSequenceNumber|TestSource_RenewalDetectsClampedSequenceNumber
	if err != nil || g.Cmp(w) > 0 {
		return resumeGapError(shardID, want, got)
	}
	return nil
}
