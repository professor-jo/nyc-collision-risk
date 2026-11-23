'''
Tracks how far the traffic producer has already read using its "watermark",
so each run only fetches new traffic data instead of repeated data.

What it does:
1. Connects to the DynamoDB table named in the WATERMARK_TABLE env variable.
   - The StreamingStack creates this table and passes its name to the Lambda.
2. Stores one row per data source; this file uses "nyc_dot_traffic".
3. get_watermark() returns the last time traffic data was processed.
   - Reads the row with a consistent read, so it sees the latest value.
   - Parses the stored ISO timestamp ("Z" is treated as UTC).
   - Rejects timestamps with no timezone instead of guessing.
   - Always returns the time in UTC.
   - On the very first run (no row yet), it starts 15 minutes in the past.
4. update_watermark(new_timestamp) saves a new watermark.
   - Converts the time to UTC and stores it as an ISO string ending in "Z".
   - Only moves the watermark forward; an older or equal time is ignored.
   - Returns True if it saved, False if it was skipped as not newer.
   - Any other DynamoDB error is raised.
'''

import os
from datetime import datetime, timedelta, timezone
from botocore.exceptions import ClientError

import boto3


WATERMARK_TABLE = os.environ["WATERMARK_TABLE"]

dynamodb = boto3.resource(
    "dynamodb",
    region_name=os.environ.get("AWS_REGION", "us-east-1"),
)

table = dynamodb.Table(WATERMARK_TABLE)

SOURCE_ID = "nyc_dot_traffic"


def get_watermark():
    response = table.get_item(
        Key={"source_id": SOURCE_ID},
        ConsistentRead=True,
    )

    item = response.get("Item")

    if item:
        timestamp = datetime.fromisoformat(
            item["last_processed_at"].replace("Z", "+00:00")
        )

        if timestamp.tzinfo is None:
            raise ValueError("Watermark must include a timezone")

        return timestamp.astimezone(timezone.utc)

    # First execution: start with a 15-minute lookback.
    return datetime.now(timezone.utc) - timedelta(minutes=15)



def update_watermark(new_timestamp):
    # Always store timestamps in UTC.
    timestamp = new_timestamp.astimezone(
        timezone.utc
    ).isoformat().replace("+00:00", "Z")

    try:
        table.update_item(
            Key={"source_id": SOURCE_ID},

            UpdateExpression=(
                "SET last_processed_at = :timestamp"
            ),

            # Never move the watermark backward.
            ConditionExpression=(
                "attribute_not_exists(last_processed_at) "
                "OR last_processed_at < :timestamp"
            ),

            ExpressionAttributeValues={
                ":timestamp": timestamp
            },
        )

        return True

    except ClientError as error:
        if (
            error.response["Error"]["Code"]
            == "ConditionalCheckFailedException"
        ):
            return False

        raise
