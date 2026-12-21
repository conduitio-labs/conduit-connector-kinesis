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

Kinesis sequence numbers only mean something inside the shard that issued them, so a position records the last sequence number of every shard (and which closed shards were fully read), as JSON with a `version` field. After a restart each shard resumes after its own last record; a shard that has no progress yet starts at the oldest record. Records can be delivered again after a crash (at-least-once), never skipped. Positions written by this version cannot be parsed by connector 0.2.x: a downgrade fails when the source starts, it does not resume at a wrong place.

With `startFromLatest: true`, the first run starts at the tip. Conduit stores a position only when it acknowledges a record, so a pipeline that was restarted before its first acknowledgement has no position, and the connector refuses to start (`kinesis.start_position_lost`) instead of starting at the tip again and skipping records. This includes an idle stream: restarting before the first record is acknowledged requires choosing where to start. The refusal covers any first run that stops before its first acknowledgement, including a processor or destination error or an API stop, and editing the connector config does not clear it; recreate the source connector, or set `startFromLatest` to `false`.

When a shard is split or merged, the connector reads the closed parent shard to its end before it reads its children, and it picks up the children while it runs.

The connector stops with an error code instead of guessing when it cannot resume safely:

| code | meaning | what to do |
| ---- | ------- | ---------- |
| `kinesis.legacy_position_ambiguous` | The saved position comes from connector 0.2.x and the stream has more than one shard. | Reset the pipeline's position and choose `startFromLatest` (see the release notes). |
| `kinesis.legacy_position_shard_mismatch` | A 0.2.x position names a shard the stream does not have. | Check `streamName`, or reset the position. |
| `kinesis.position_invalid` | The saved position cannot be read. | Reset the position. |
| `kinesis.position_version_unsupported` | The saved position was written by a newer connector version. | Run that version, or reset the position. |
| `kinesis.shard_missing` | The position has unfinished progress for a shard that the stream no longer has. | Check `streamName` and the stream's retention; reset the position to accept the loss. |
| `kinesis.position_expired` | Kinesis refuses the saved sequence number of a shard. | Check `streamName` and the stream's retention; reset the position to accept the loss. |
| `kinesis.position_regression` | A record arrived that is not after the previous record of its shard. | Reset the position and report it. |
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
