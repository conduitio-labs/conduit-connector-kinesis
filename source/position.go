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

	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Position format.
//
// Kinesis sequence numbers are only meaningful inside the shard that issued
// them, so a position has to say where every shard is. A position (version 1)
// is a JSON document:
//
//	{"version":1,"serverStartedAt":"...","shards":{"shardId-0":{"sequenceNumber":"4968..."},"shardId-1":{"done":true}}}
//
// "shards" maps a shard ID to the sequence number of the last record of that
// shard that the source handed to Read, or marks the shard as drained
// ("done": a closed shard whose records were all read). "serverStartedAt" is
// set only when the pipeline first started from LATEST; it anchors the shards
// that have no entry yet. It is AWS's clock, not the Conduit host's (see
// startAnchor). Connector 0.3.0 wrote "startedAt" from the host clock instead;
// that value is not trusted and is ignored (see startFor).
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
	// CodePositionExpired: Kinesis refuses the saved sequence number of a
	// shard (for instance because it is past the stream's retention).
	CodePositionExpired = "kinesis.position_expired"
	// CodePositionRegression: a record arrived that is not after the last
	// record of its shard.
	CodePositionRegression = "kinesis.position_regression"
	// CodeStartPositionLost: the pipeline has run before, nothing was
	// acknowledged, and startFromLatest would start at the tip again.
	CodeStartPositionLost = "kinesis.start_position_lost"
	// CodeServerTimeUnavailable: a first start from LATEST needs the time of
	// the Kinesis service to anchor the shards that have no record yet, and
	// the service response had no usable Date header.
	CodeServerTimeUnavailable = "kinesis.server_time_unavailable"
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
// from inside the connector.
const resetFix = "discard the saved position of this pipeline (recreate the pipeline, or reset the source's position) " +
	"and choose where to start: startFromLatest=false re-reads the stream from the oldest retained record " +
	"(records already delivered are delivered again), startFromLatest=true starts at the tip " +
	"(records written while the pipeline was stopped are not read)"

// legacyPosition is the version 0.2.x position. It is still the record key,
// which identifies a record by its shard and sequence number.
type legacyPosition struct {
	SequenceNumber string `json:"sequenceNumber"`
	ShardID        string `json:"shardId"`
}

// shardPosition is the progress of one shard.
type shardPosition struct {
	// SequenceNumber is the sequence number of the last record of the shard
	// that was returned by Read. Empty only for a done shard that never
	// delivered a record.
	SequenceNumber string `json:"sequenceNumber,omitempty"`
	// Done is true when the shard is closed and all its records were read.
	Done bool `json:"done,omitempty"`
}

// position is the decoded version 1 position.
type position struct {
	// DowngradeGuard is always downgradeGuard; see there.
	DowngradeGuard int `json:"sequenceNumber"`

	Version int `json:"version"`
	// ServerStartedAt is when the pipeline first started from LATEST, by the
	// clock of the Kinesis service (see startAnchor). Nil otherwise.
	ServerStartedAt *time.Time               `json:"serverStartedAt,omitempty"`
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
	if p.ServerStartedAt != nil {
		t := *p.ServerStartedAt
		c.ServerStartedAt = &t
	}
	for k, v := range p.Shards {
		c.Shards[k] = v
	}
	return c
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
	p := position{DowngradeGuard: downgradeGuard, Version: positionVersion, ServerStartedAt: w.ServerStartedAt, Shards: w.Shards}
	if p.Shards == nil {
		p.Shards = map[string]shardPosition{}
	}
	for id, sp := range p.Shards {
		if id == "" {
			return decoded{}, invalidPosition("the saved position has a shard with an empty ID", nil)
		}
		if !sp.Done && sp.SequenceNumber == "" {
			return decoded{}, invalidPosition(fmt.Sprintf("shard %s has neither a sequence number nor done=true", id), nil)
		}
		if sp.SequenceNumber != "" {
			if _, err := parseSequenceNumber(sp.SequenceNumber); err != nil {
				return decoded{}, invalidPosition(fmt.Sprintf("shard %s has an invalid sequence number", id), err)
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
// shard. Invariant: positions are monotonic per shard, so a record that is not
// after the shard's last one is refused instead of moving the position back.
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
	t.pos.Shards[shard] = shardPosition{SequenceNumber: seq}
	return nil
}

// markDone records that shard was closed and drained.
func (t *tracker) markDone(shard string) {
	cur := t.pos.Shards[shard]
	cur.Done = true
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
}

// resolvePosition turns the saved position and the stream's shard listing
// into the state to start from, or into an error that stops the pipeline.
//
// There is no case in which an unreadable or unverifiable position is
// replaced by LATEST or TRIM_HORIZON: that could skip or silently re-read
// records.
//
// hostNow is the Conduit host's clock and serverNow the Kinesis service's (nil
// when the response had no usable Date header); see startAnchor.
func resolvePosition(listing []types.Shard, raw opencdc.Position, startFromLatest, firstRun bool, hostNow time.Time, serverNow *time.Time) (resumeState, error) {
	if len(raw) == 0 {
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
			at, err := startAnchor(hostNow, serverNow)
			if err != nil {
				return resumeState{}, err
			}
			p.ServerStartedAt = &at
		}
		return resumeState{pos: p, fresh: true}, nil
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
	return resumeState{pos: p}, nil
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
// ApproximateArrivalTimestamp, and the Date header's one-second resolution. A
// duplicate is acceptable, a skipped record is not.
const anchorMargin = 5 * time.Second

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
	// guard: start-anchor-server-time tests=TestStartAnchor|TestSource_StartFromLatestSkewedHostClock
	if serverNow.Before(hostNow) {
		return serverNow.UTC(), nil
	}
	return hostNow.UTC(), nil
}

// startFor returns where a shard subscription starts.
//
//   - A shard with progress resumes AT its last sequence number, so the record
//     the saved position ends on is delivered again first. That record is the
//     proof that nothing between it and the next one expired (verifyResume);
//     AFTER_SEQUENCE_NUMBER would leave no way to tell a clamped start from a
//     continuous one.
//   - A shard without progress starts at the oldest record (TRIM_HORIZON), or at
//     the time the pipeline started when it started from LATEST. Never at LATEST
//     later on: the shard may have received records since, and LATEST would skip
//     them. A duplicate is acceptable, a skipped record is not.
//   - On a first start the initial shards honor startFromLatest.
func startFor(shardID string, st resumeState, initial, startFromLatest bool) types.StartingPosition {
	if sp, ok := st.pos.Shards[shardID]; ok && sp.SequenceNumber != "" {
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

// expiredError wraps an error from Kinesis for a subscription that resumes
// after a saved sequence number.
func expiredError(shardID, seq string, err error) error {
	var invalid *types.InvalidArgumentException
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &invalid) && !errors.As(err, &notFound) {
		return err
	}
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
		Fix: "check that streamName points to the stream the pipeline was reading; if a shard had no new record for longer " +
			"than the retention period this also happens without a loss; " + resetFix,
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
