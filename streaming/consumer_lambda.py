'''
5.4
This is the AWS Lambda that consumes events from the Kinesis stream.

Kinesis will trigger it with a batch of records. For each record it:

1. Decodes the base64 record data back into the JSON event the producer
   Lambda sent.
2. Skips events already seen in the same batch (same event_id).
3. For traffic events, adds the road link's H3 cell (resolution 9) and
   writes the reading to the latest-traffic DynamoDB table, keeping only
   the newest reading per link_id.
   For weather events, writes the reading to the latest-weather DynamoDB
   table, keeping only the newest reading per location_id.
4. Reports records that hit a temporary DynamoDB error back to Kinesis.
   Kinesis then retries from the lowest failed sequence number, so later
   records in the batch can be delivered again too. The conditional
   writes make those replays safe: an older or repeated reading never
   overwrites a newer one in either table.
'''

import base64
import json
import copy
import h3
import os
import boto3

from datetime import datetime, timezone, timedelta
from decimal import Decimal

from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError
from event_freshness import is_event_fresh


def get_latest_traffic_table():
    return boto3.resource("dynamodb").Table(
        os.environ["LATEST_TRAFFIC_TABLE_NAME"]
    )

def write_latest_traffic(table, event):
    location = event["location"]
    observation_time = datetime.fromisoformat(event["observed_at"])
    observed_at = observation_time.astimezone(timezone.utc).isoformat(
        timespec="microseconds"
    )
    expires_at = int((observation_time + timedelta(hours=24)).timestamp())

    item = {
        "link_id": location["link_id"],
        "event_id": event["event_id"],
        "observed_at": observed_at,
        "h3_res9": location.get("h3_res9"),
        # DynamoDB TTL deletes the item about 24 hours after the reading.
        "expires_at": expires_at,
    }
    for name in ("speed_mph", "travel_time_seconds"):
        value = event["measurements"].get(name)
        if value is not None:
            item[name] = Decimal(str(value))

    try:
        table.put_item(
            Item=item,
            ConditionExpression=(
                Attr("observed_at").not_exists()
                | Attr("observed_at").lt(observed_at)
            ),
        )
    except ClientError as error:
        if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise

    return True




def write_latest_weather(table, event):
    observation_time = datetime.fromisoformat(event["observed_at"])
    observed_at = observation_time.astimezone(timezone.utc).isoformat(
        timespec="microseconds"
    )
    expires_at = int((observation_time + timedelta(hours=24)).timestamp())

    item = {
        "location_id": "manhattan",
        "event_id": event["event_id"],
        "observed_at": observed_at,
        # DynamoDB TTL deletes the item about 24 hours after the reading.
        "expires_at": expires_at,
    }
    for name, value in event["measurements"].items():
        if value is not None:
            item[name] = Decimal(str(value))

    try:
        table.put_item(
            Item=item,
            ConditionExpression=(
                Attr("observed_at").not_exists()
                | Attr("observed_at").lt(observed_at)
            ),
        )
    except ClientError as error:
        if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise

    return True


# DynamoDB errors that go away on retry. A record that hits one is
# reported back to Kinesis, which retries from that record onward.
RETRYABLE_ERROR_CODES = {
    "ProvisionedThroughputExceededException",
    "ThrottlingException",
    "RequestLimitExceeded",
    "InternalServerError",
}

# Created on first use and reused while the Lambda container stays warm.
latest_traffic_table = None
latest_weather_table = None


def lambda_handler(event, context):
    global latest_traffic_table, latest_weather_table

    seen_event_ids = set()
    duplicate_count = 0
    stale_count = 0
    batch_item_failures = []

    for record in event["Records"]:
        encoded_data = record["kinesis"]["data"]
        payload_bytes = base64.b64decode(encoded_data, validate=True)
        decoded_event = json.loads(payload_bytes.decode("utf-8"))

        # Kinesis can deliver the same event twice; skip repeats in a batch.
        event_id = decoded_event["event_id"]
        if event_id in seen_event_ids:
            duplicate_count += 1
            continue
        seen_event_ids.add(event_id)

        # Do not store old observations as current conditions
        if not is_event_fresh(decoded_event):
            stale_count += 1
            continue

        # Weather events go into the latest-weather table.
        if decoded_event["event_type"] == "weather":
            if latest_weather_table is None:
                latest_weather_table = boto3.resource("dynamodb").Table(
                    os.environ["LATEST_WEATHER_TABLE_NAME"]
                )

            try:
                write_latest_weather(latest_weather_table, decoded_event)
            except ClientError as error:
                if error.response["Error"]["Code"] not in RETRYABLE_ERROR_CODES:
                    raise

                batch_item_failures.append({
                    "itemIdentifier": record["kinesis"]["sequenceNumber"],
                })
            continue

        # Only traffic events go into the latest-traffic table.
        if decoded_event["event_type"] != "traffic":
            continue

        # Add the H3 cell without changing the decoded event itself.
        traffic_event = copy.deepcopy(decoded_event)
        traffic_event["location"]["h3_res9"] = traffic_link_to_h3(
            traffic_event["location"].get("link_points")
        )

        if latest_traffic_table is None:
            latest_traffic_table = get_latest_traffic_table()

        try:
            write_latest_traffic(latest_traffic_table, traffic_event)
        except ClientError as error:
            if error.response["Error"]["Code"] not in RETRYABLE_ERROR_CODES:
                raise

            batch_item_failures.append({
                "itemIdentifier": record["kinesis"]["sequenceNumber"],
            })

    print(
        f"Processed {len(event['Records'])} records, "
        f"skipped {duplicate_count} duplicates, "
        f"skipped {stale_count} stale observations, "
        f"{len(batch_item_failures)} to retry"
    )

    # With report_batch_item_failures=True, Kinesis retries from the lowest
    # failed sequence number, so later records may be redelivered as well;
    # the conditional writes keep those replays from rolling data back.
    return {"batchItemFailures": batch_item_failures}



def traffic_link_to_h3(link_points):
    if not isinstance(link_points, str) or not link_points.strip():
        return None

    first_point = link_points.split(maxsplit=1)[0]
    try:
        latitude, longitude = map(float, first_point.split(","))
    except ValueError:
        return None

    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return None

    return h3.latlng_to_cell(latitude, longitude, 9)