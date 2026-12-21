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

Kinesis sequence numbers only mean something inside the shard that issued them, so a position records the last sequence number of every shard (and which closed shards were fully read), as JSON with a `version` field. After a restart each shard resumes at its own last record: the subscription starts `AT_SEQUENCE_NUMBER` of that record, and the connector requires the first record Kinesis delivers to be that record or an earlier one before it reads on (they were delivered before and are not delivered again). Kinesis removes the oldest records first, so while that record is in the stream no later record has expired. If it is not (it is older than the stream's retention period), the connector stops with `kinesis.position_expired` instead of reading on from wherever Kinesis starts; it does not depend on whether Kinesis rejects an expired sequence number or serves the oldest record it still has. A subscription renewal while the pipeline runs that resumes at a record is checked the same way (a renewal after an event without records resumes after its continuation number, where there is nothing to check). A shard that has no progress yet starts at the oldest record, or, for a pipeline that started with `startFromLatest: true`, at the time it first started. Records can be delivered again after a crash (at-least-once), never skipped. Positions written by this version cannot be parsed by connector 0.2.x: a downgrade fails when the source starts, it does not resume at a wrong place.

The time a `startFromLatest` pipeline first started is taken from AWS's clock (the `Date` header of a Kinesis response received before any shard is subscribed), or from the host clock when that is earlier, minus 5 seconds. Kinesis compares it with its own arrival timestamps, so a Conduit host whose clock runs ahead of AWS does not move it later. Connector 0.3.0 used the host clock alone; the start time it saved (`startedAt`) is ignored, and a shard without progress in such a position starts at the oldest record: records written before the pipeline started can be read, none is skipped.

With `startFromLatest: true`, the first run starts at the tip. Conduit stores a position only when it acknowledges a record, so a pipeline that was restarted before its first acknowledgement has no position, and the connector refuses to start (`kinesis.start_position_lost`) instead of starting at the tip again and skipping records. This includes an idle stream: restarting before the first record is acknowledged requires choosing where to start. The refusal covers any first run that stops before its first acknowledgement, including a processor or destination error or an API stop, and editing the connector config does not clear it; recreate the source connector (for a pipeline provisioned from a YAML file: change the connector's ID, or delete and recreate the pipeline), or set `startFromLatest` to `false`.

Two cases are not covered by that refusal, because the connector cannot tell them from a first run. In both, a `startFromLatest: true` source that has no saved position starts at the tip, and skips every record written since the pipeline first started that was not acknowledged: records that were read but not acknowledged, and everything written while Conduit was down. The amount has no bound.

- Conduit is killed (`kill -9`, a crash, not a graceful stop) within about 1 second of the pipeline's first start, before it stores that the connector has run ([conduit#3813](https://github.com/ConduitIO/conduit/issues/3813)).
- The connector was created by a Conduit version that did not have connector lifecycle events and has not been started since by one that has; Conduit then reports its first start under the newer version as the connector's first run.

When a shard is split or merged, the connector reads the closed parent shard to its end before it reads its children, and it picks up the children while it runs.

The connector stops with an error code instead of guessing when it cannot resume safely:

| code | meaning | what to do |
| ---- | ------- | ---------- |
| `kinesis.legacy_position_ambiguous` | The saved position comes from connector 0.2.x and the stream has more than one shard. | Reset the pipeline's position and choose `startFromLatest` (see the release notes). |
| `kinesis.legacy_position_shard_mismatch` | A 0.2.x position names a shard the stream does not have. | Check `streamName`, or reset the position. |
| `kinesis.position_invalid` | The saved position cannot be read. | Reset the position. |
| `kinesis.position_version_unsupported` | The saved position was written by a newer connector version. | Run that version, or reset the position. |
| `kinesis.shard_missing` | The position has unfinished progress for a shard that the stream no longer has. | Check `streamName` and the stream's retention; reset the position to accept the loss. |
| `kinesis.position_expired` | The record a shard resumes at is no longer in the stream (Kinesis refused its sequence number, or started the subscription somewhere else), so records after it may have expired before they were read. A shard that received no record for longer than the retention period also stops with this code, without a loss. | Check `streamName` and the stream's retention; reset the position to accept the loss. |
| `kinesis.position_regression` | A record arrived that is not after the previous record of its shard. | Reset the position and report it. |
| `kinesis.server_time_unavailable` | `startFromLatest` is `true` on a first run and the Kinesis response had no usable `Date` header, so the start time cannot be taken from AWS's clock. | Check that nothing between Conduit and the endpoint strips the `Date` header, or set `startFromLatest` to `false`. |
| `kinesis.start_position_lost` | `startFromLatest` is `true`, the pipeline has run before and no record was acknowledged, so no position was saved and the point it started from is unknown. | Set `startFromLatest` to `false` to re-read from the oldest retained record, or recreate the source connector to start at the tip and accept that records written since it first started are not read. |

To reset the position, recreate the pipeline or reset the source's position, then set `startFromLatest` to `false` to read from the oldest retained record (records already delivered are delivered again) or to `true` to start at the tip (records written while the pipeline was stopped are not read).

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
