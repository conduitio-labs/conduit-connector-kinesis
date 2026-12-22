# Conduit Connector for AWS Kinesis

[Conduit](https://conduit.io) for [AWS Kinesis](https://aws.amazon.com/kinesis/).

## How to build?

Run `make build` to build the connector.

## Testing

Run `make test-integration` to run the integration tests.

The Docker compose file at `test/docker-compose.yml` can be used to run the required resource (AWS Kinesis via Localstack) locally.

## Source

The Source connector for AWS Kinesis opens subscriptions to each of the available shards in the stream and pushes records into the buffer until the subscription is up to date (all present source records read), at which point it switches to capturing the latest events in the stream. Every 5 minutes (the lifetime of the subscription), the subscription to the shard is refreshed.

### Configuration

| name                  | description                                                          | required | default value |
| --------------------- | -------------------------------------------------------------------- | -------- | ------------- |
| `aws.accessKeyId`     | Access Key ID associated with your AWS resources                     | true     | ""            |
| `aws.secretAccessKey` | Secret Access Key associated with your AWS resources                 | true     | ""            |
| `aws.region`          | Region associated with your AWS resources                            | true     | ""            |
| `aws.url`             | The URL for AWS (useful when testing the connector with localstack). | false    | ""            |
| `streamName`          | The AWS Kinesis stream name                                          | true     | ""            |
| `startFromLatest`     | Set this value to true to ignore any records already in the stream   | false    | false         |

### Position and resuming

Kinesis sequence numbers only mean something inside the shard that issued them, so a position records the last sequence number of every shard (and which closed shards were fully read), as JSON with a `version` field. After a restart each shard resumes at its own last record: the subscription starts `AT_SEQUENCE_NUMBER` of that record, and the connector requires the first record Kinesis delivers to be that record or an earlier one before it reads on (they were delivered before and are not delivered again). Kinesis removes the oldest records first, so while that record is in the stream no later record has expired. If it is not (it is older than the stream's retention period), the connector stops with `kinesis.position_expired` instead of reading on from wherever Kinesis starts; it does not depend on whether Kinesis rejects an expired sequence number or serves the oldest record it still has. A subscription renewal while the pipeline runs that resumes at a record is checked the same way.

A shard that receives no records keeps getting events without records from Kinesis. When such an event says the subscription has read everything (`MillisBehindLatest` 0), its continuation sequence number is where the shard resumes: subscription renewals start after it, so a shard that is idle for longer than the retention period keeps running. A continuation number has no record to check a subscription with, so its age is checked instead: before every renewal the connector lists the shards and compares the time the number was verified with the `Date` of that response minus the retention period, with 5 minutes to spare. If the source could not hand records on for longer than that (a destination that stopped acknowledging), the renewal starts at the shard's last record, which the subscription verifies, or stops with `kinesis.position_expired` when the shard has none. The number is also saved in the position (`continuationSequenceNumber`, with `verifiedAt`, the time by AWS's clock at which the shard was listed open before the subscription that sent it started), and a restart resumes after it as long as `verifiedAt` is within the stream's retention period, because every record after the number arrived after that time. Conduit saves a position only when it acknowledges a record, so the number reaches the saved position with the next record read from any shard.

A shard that has no progress yet starts at the oldest record, or, for a pipeline that started with `startFromLatest: true`, at the time it first started. On a restart, the connector checks that the records such a shard has to read are still within the stream's retention period (`RetentionPeriodHours` from `DescribeStream`, compared with the `Date` header of a Kinesis response): records written since the pipeline first started (`serverStartedAt`, or `serverHorizonAt` for a pipeline that started at the oldest record), and for a child shard, since its parents were last read. Kinesis keeps sending caught-up events on a shard that is already closed, up to its final event, so only events of a subscription that started while the shard was listed open move the time its child shards are checked with. If they may not be, it stops with `kinesis.position_expired` before it creates anything in AWS. Records can be delivered again after a crash (at-least-once), never skipped. Positions written by this version cannot be parsed by connector 0.2.x: a downgrade fails when the source starts, it does not resume at a wrong place.

The time a `startFromLatest` pipeline first started is taken from AWS's clock (the `Date` header of a Kinesis response received before any shard is subscribed), or from the host clock when that is earlier, minus 5 minutes. Kinesis compares it with its own arrival timestamps, so a Conduit host whose clock runs ahead of AWS does not move it later, and the 5 minutes cover a difference between AWS's hosts; a restart can read up to 5 minutes of records again. If the host clock and the `Date` header of any Kinesis response the connector uses differ by more than those 5 minutes, in either direction, the source stops with `kinesis.clock_skew` instead: one of them is wrong, and the start time, the retention checks below and the times saved with continuation numbers all rely on them. Two clocks that are both wrong but within 5 minutes of each other pass that check, and then the direction decides: (1) both more than 5 minutes ahead of AWS's real time at a first start make the start time late, and records written in between are skipped; either clock behind only re-reads records. (2) A `Date` header more than 5 minutes behind AWS's real time can let a retention check pass after records expired, when the check is against a time AWS stamped on a record (a parent shard's last record, for a child shard that starts at its oldest record) or against the 0.3.0 floor below; a `Date` ahead only stops early. (3) Checks against a time that itself came from a `Date` header (the time saved with a continuation number, the pipeline's start time) are not affected by an error that stays the same, in either direction; an expiry can be missed only if the `Date` header's error fell by more than 5 minutes between saving that time and checking it (it ran ahead then, or runs behind now). A resume at a saved record does not depend on any clock: the first record delivered is verified. Connector 0.3.0 used the host clock alone; the start time it saved (`startedAt`) is ignored, and a shard without progress in such a position starts at the oldest record: records written before the pipeline started can be read, none is skipped. A position written by 0.3.0 has no AWS time, so a shard without progress in it is checked against the time 0.3.0's position format was introduced (2026-12-21 14:00 UTC): with a 24 hour retention period, such a restart stops with `kinesis.position_expired` from 2026-12-22 13:55 UTC onwards, also for a pipeline that never stopped; the error says so. To avoid it, upgrade before then and let the pipeline run until it acknowledges a record after its shards caught up (a few seconds): the saved position then carries AWS times. After that time, follow the reset steps below.

With `startFromLatest: true`, the first run starts at the tip. Conduit stores a position only when it acknowledges a record, so a pipeline that was restarted before its first acknowledgement has no position, and the connector refuses to start (`kinesis.start_position_lost`) instead of starting at the tip again and skipping records. This includes an idle stream: restarting before the first record is acknowledged requires choosing where to start. The refusal covers any first run that stops before its first acknowledgement, including a processor or destination error or an API stop, and editing the connector config does not clear it; recreate the source connector (for a pipeline provisioned from a YAML file: change the connector's ID, or delete and recreate the pipeline), or set `startFromLatest` to `false`.

Two cases are not covered by that refusal, because the connector cannot tell them from a first run. In both, a `startFromLatest: true` source that has no saved position starts at the tip, and skips every record written since the pipeline first started that was not acknowledged: records that were read but not acknowledged, and everything written while Conduit was down. The amount has no bound. With `startFromLatest: false` the same cases start at the oldest record, which loses nothing unless Conduit was down for longer than the retention period.

- Conduit is killed (`kill -9`, a crash, not a graceful stop) within about 1 second of the pipeline's first start, before it stores that the connector has run ([conduit#3813](https://github.com/ConduitIO/conduit/issues/3813)). Fixed in Conduit by [conduit#3814](https://github.com/ConduitIO/conduit/pull/3814) (commit `cddd2b6`), which stores it before the connector opens. The fix is in Conduit nightlies from `v0.24.0-nightly.20261222` and will be in the next stable release; on earlier Conduit versions the window is open.
- The connector ran but has no saved position and Conduit has no record that it ran: it was created and run by a Conduit version without connector lifecycle events, and no record was acknowledged. Conduit then reports its first start under a newer version as the connector's first run. This is tracked as an engine bug in [conduit#3816](https://github.com/ConduitIO/conduit/issues/3816), to be fixed in Conduit by failing closed for existing connectors; the connector keeps no state outside the position and cannot detect it.

When a shard is split or merged, the connector reads the closed parent shard to its end before it reads its children, and it picks up the children while it runs.

The connector stops with an error code instead of guessing when it cannot resume safely:

| code | meaning | what to do |
| ---- | ------- | ---------- |
| `kinesis.legacy_position_ambiguous` | The saved position comes from connector 0.2.x and the stream has more than one shard. | Reset the pipeline's position and choose `startFromLatest` (see the release notes). |
| `kinesis.legacy_position_shard_mismatch` | A 0.2.x position names a shard the stream does not have. | Check `streamName`, or reset the position. |
| `kinesis.position_invalid` | The saved position cannot be read. | Reset the position. |
| `kinesis.position_version_unsupported` | The saved position was written by a newer connector version. | Run that version, or reset the position. |
| `kinesis.shard_missing` | The position has unfinished progress for a shard that the stream no longer has. | Check `streamName` and the stream's retention; reset the position to accept the loss. |
| `kinesis.position_expired` | The record a shard resumes at is no longer in the stream (Kinesis refused its sequence number, or started the subscription somewhere else), or the records a shard without a record to resume at has to read (since its continuation number, since the pipeline first started, or since its parent shards were last read) may be older than the stream's retention period. Records after it may have expired before they were read. It also happens, without a loss, when the pipeline read no record from any shard for longer than the retention period before it stopped, because no newer position was saved. While running, it happens when a shard's resume point is a continuation number older than the retention period and the shard has no record to resume at: the destination stopped acknowledging for that long. For a position written by 0.3.0 it can happen without a stop (see Position). | Check `streamName` and the stream's retention; reset the position to accept the loss. |
| `kinesis.consumer_not_found` | Kinesis does not know the enhanced fan-out consumer the source registered, for instance because something else deregistered it. | Restart the pipeline: the source registers a new consumer and resumes from its position. Check what deregisters consumers named `conduit-connector-kinesis-source-*`. |
| `kinesis.resource_not_found` | Kinesis does not know the stream or shard a subscription named. | Check `streamName`, and that the stream was not deleted or recreated. |
| `kinesis.position_regression` | A record arrived that is not after the previous record of its shard. | Reset the position and report it. |
| `kinesis.server_time_unavailable` | The Kinesis response had no usable `Date` header, and AWS's clock was needed: for the start time of a first run with `startFromLatest: true`, or on a restart to check a shard without a record to resume at against the retention period. | Check that nothing between Conduit and the endpoint strips the `Date` header. |
| `kinesis.clock_skew` | The Conduit host's clock and the `Date` header of a Kinesis response differ by more than 5 minutes, in either direction. The start time of a `startFromLatest` pipeline, the retention checks and the times saved with continuation numbers rely on both, and with one of them wrong records could be skipped. The error names both times and the difference. | Synchronize the host clock with NTP, or fix the proxy between Conduit and the endpoint that rewrites the `Date` header, and restart. The position does not need a reset. |
| `kinesis.start_position_lost` | `startFromLatest` is `true`, the pipeline has run before and no record was acknowledged, so no position was saved and the point it started from is unknown. | Set `startFromLatest` to `false` to re-read from the oldest retained record, or recreate the source connector to start at the tip and accept that records written since it first started are not read. |

To reset the position:

- With `startFromLatest: false`, reset the source's position (or recreate the pipeline). The source reads from the oldest retained record; records already delivered are delivered again.
- With `startFromLatest: true`, a reset of the position alone fails with `kinesis.start_position_lost`, because Conduit runs the first-start step only for a new connector. Either recreate the source connector, which then starts at the tip and does not read the records written while the pipeline was stopped, or set `startFromLatest` to `false` and reset the position.

[Here's](./source/pipeline.example.yaml) an example of a complete configuration pipeline for a Kinesis source connector.

## Destination

The Destination connector for AWS Kinesis writes records to the stream either to a single shard or to multiple shards through `partitionKey`. The size limit for a single record is 1MB, attempting to write a single record's data which is greater than 1MB will result in an error.

By default the partition key will consist of the record key. If the record key exceeds 256 unicode characters, the key will be trimmed at the end to fit the max partition key size.

If given a partition key go template, the key will be generated from the given template, with the record data as the main data context.

The destination supports multicollection mode, where the kinesis stream name is determined at runtime, based on the `opencdc.collection` metadata field or a given go template. If no stream name is found, the destination will output a stream not found error.

### Configuration

| name                   | description                                                                                                                                                                                                                                                            | required | default value |
| ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | ------------- |
| `aws.accessKeyId`      | Access Key ID associated with your AWS resources                                                                                                                                                                                                                       | true     | ""            |
| `aws.secretAccessKey`  | Secret Access Key associated with your AWS resources                                                                                                                                                                                                                   | true     | ""            |
| `aws.region`           | Region associated with your AWS resources                                                                                                                                                                                                                              | true     | ""            |
| `aws.url`              | The URL for AWS (useful when testing the connector with localstack).                                                                                                                                                                                                   | false    | ""            |
| `streamName`           | streamName is the Kinesis stream name. It can contain a [Go template](https://pkg.go.dev/text/template) that will be executed for each record to determine the stream name. By default, the stream name will come from the `opencdc.collection` record metadata field. | false    | ``            |
| `partitionKeyTemplate` | The go template that will be used to generate partition keys. By default empty, which will generate partition keys from the record key string representation.                                                                                                          | false    | ""            |

[Here's](./destination/pipeline.example.yaml) an example of a complete configuration pipeline for a Kinesis destination connector.
