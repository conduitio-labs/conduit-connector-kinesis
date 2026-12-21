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

package destination

import (
	"context"
	"testing"

	testutils "github.com/conduitio-labs/conduit-connector-kinesis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

func TestCreatePutRequestInput(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	testDriver := sdk.ConfigurableAcceptanceTestDriver{}

	record1 := testDriver.GenerateRecord(t, opencdc.OperationCreate)
	record1.Key = opencdc.RawData("key1")
	record2 := testDriver.GenerateRecord(t, opencdc.OperationCreate)
	record2.Key = opencdc.RawData("key2")
	record3 := testDriver.GenerateRecord(t, opencdc.OperationCreate)
	record3.Key = opencdc.RawData("key3")
	record4 := testDriver.GenerateRecord(t, opencdc.OperationCreate)

	// make last record have a key greater than 256 characters to trigger the key length overflow path
	var record4Key string
	for i := 0; i < 257; i++ {
		record4Key += "x"
	}
	record4.Key = opencdc.RawData(record4Key)

	records := []opencdc.Record{record1, record2, record3, record4}

	{
		dest := &Destination{}

		cfg := configureDest(dest, "random-stream")
		cfg.PartitionKeyTemplate = "partitionKey"

		is.NoErr(dest.init(ctx))

		request, err := dest.createPutRequestInput(ctx, records, "streamName")
		is.NoErr(err)

		for i, req := range request.Records {
			is.Equal(*req.PartitionKey, "partitionKey")
			is.Equal(req.Data, records[i].Bytes())
		}
	}

	{
		dest := Destination{config: Config{}}

		is.NoErr(dest.init(ctx))

		request, err := dest.createPutRequestInput(ctx, records, "streamName")
		is.NoErr(err)

		for i, req := range request.Records {
			is.Equal(req.Data, records[i].Bytes())
			if l := len(*req.PartitionKey); l > len("keyx") {
				is.Equal(l, 256) // partition key should be about 256 characters
			} else {
				is.Equal(*req.PartitionKey, string(records[i].Key.Bytes()))
			}
		}
	}
}

func TestPartitionKey(t *testing.T) {
	t.Run("with partition key template defined", func(t *testing.T) {
		ctx := context.Background()
		is := is.New(t)
		d := &Destination{}

		cfg := configureDest(d, "random-stream")
		cfg.PartitionKeyTemplate = `{{ printf "%s" .Position }}`

		is.NoErr(d.init(ctx))

		expectedPartitionKey := opencdc.Position("test-partition-key")

		partitionKey, err := d.partitionKey(ctx, opencdc.Record{
			Position: expectedPartitionKey,
		})
		is.NoErr(err)
		is.Equal(partitionKey, string(expectedPartitionKey))
	})

	t.Run("with no partition key template defined", func(t *testing.T) {
		ctx := context.Background()
		is := is.New(t)
		d := Destination{}
		is.NoErr(d.init(ctx))

		expectedPartitionKey := opencdc.RawData("test-position")

		partitionKey, err := d.partitionKey(ctx, opencdc.Record{
			Key: expectedPartitionKey,
		})
		is.NoErr(err)
		is.Equal(partitionKey, string(expectedPartitionKey))
	})
}

func configureDest(d sdk.Destination, streamName string) *Config {
	cfg := d.Config().(*Config)
	cfg.AWSRegion = "us-east-1"
	cfg.AWSAccessKeyID = "accesskeymock"
	cfg.AWSSecretAccessKey = "accesssecretmock"
	cfg.AWSURL = testutils.LocalstackURL()
	cfg.StreamName = streamName

	return cfg
}
