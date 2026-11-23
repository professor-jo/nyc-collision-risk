'''
This is the AWS Lambda that produces events for the streaming pipeline.

Each time it runs, it:
1. Fetches NYC DOT traffic records added since the last watermark
   (minus a 5-minute overlap for late records), 100 per page.
   - Stops with an error after 10 full pages instead of sending partial data.
2. Fetches the current Manhattan weather from Open-Meteo.
3. Turns each record into a standard event and checks its structure.
4. Keeps only fresh events, so stale readings aren't sent.
5. Sends the events to the Kinesis stream, retrying failed records up to
   3 times, and raises an error if any still fail.
6. Returns how many records were fetched, validated and published.
'''

import os
import boto3
import json
import time
import logging
from urllib.parse import urlencode
from urllib.request import urlopen

from normalize_traffic import normalize_traffic
from normalize_weather import normalize_weather
from event_contract import validate_event
from event_freshness import is_event_fresh
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from watermark import get_watermark, update_watermark


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

TRAFFIC_API = (
    "https://data.cityofnewyork.us/"
    "resource/i4gi-tjb9.json"
)

WEATHER_API = "https://api.open-meteo.com/v1/forecast"

KINESIS_STREAM_NAME = os.environ.get(
    "KINESIS_STREAM_NAME",
    "nyc-collision-traffic-weather"
)

kinesis_client = boto3.client(
    "kinesis",
    region_name=os.environ.get("AWS_REGION", "us-east-1")
)


def fetch_json(base_url, params):
    url = base_url + "?" + urlencode(params)

    with urlopen(url, timeout=30) as response:
        return json.load(response)



def fetch_traffic():
    # Retrieve the last processed timestamp.
    watermark = get_watermark()

    # Re-fetch a small overlap to catch delayed records.
    start_utc = watermark - timedelta(minutes=5)

    # Freeze the query's upper boundary.
    end_utc = datetime.now(timezone.utc)

    ny_timezone = ZoneInfo("America/New_York")

    start_local = start_utc.astimezone(
        ny_timezone
    ).strftime("%Y-%m-%dT%H:%M:%S")

    end_local = end_utc.astimezone(
        ny_timezone
    ).strftime("%Y-%m-%dT%H:%M:%S")

    page_size = 100
    max_pages = 10
    all_records = []

    for page in range(max_pages):
        params = {
            "$select": (
                "link_id,speed,travel_time,"
                "data_as_of,borough,link_points"
            ),
            "$where": (
                f"data_as_of >= '{start_local}' "
                f"AND data_as_of < '{end_local}'"
            ),
            "$order": "data_as_of ASC, link_id ASC",
            "$limit": page_size,
            "$offset": page * page_size,
        }

        records = fetch_json(TRAFFIC_API, params)
        all_records.extend(records)

        if len(records) < page_size:
            return all_records

    # Never silently proceed with incomplete retrieval.
    raise RuntimeError(
        "Traffic pagination limit reached. "
        "Watermark must not advance."
    )



def fetch_weather():
    params = {
        "latitude": 40.7831,
        "longitude": -73.9712,
        "current": (
            "temperature_2m,precipitation,rain,"
            "wind_speed_10m,weather_code"
        ),
        "timezone": "UTC",
    }

    return fetch_json(WEATHER_API, params)




def publish_batch(events):
    if not events:
        return 0

    records = [
        {
            "Data": json.dumps(event).encode("utf-8"),
            "PartitionKey": (
                f"{event['event_type']}|{event['source']}"
            ),
        }
        for event in events
    ]

    pending = records
    max_attempts = 3

    for attempt in range(max_attempts):
        response = kinesis_client.put_records(
            StreamName=KINESIS_STREAM_NAME,
            Records=pending,
        )

        failed = []

        for record, result in zip(
            pending, response["Records"]
        ):
            if "ErrorCode" in result:
                failed.append(record)

        if not failed:
            return len(records)

        pending = failed

        logger.warning(
            "Attempt %s: %s records failed",
            attempt + 1,
            len(pending),
        )

        if attempt < max_attempts - 1:
            time.sleep(2 ** attempt)

    raise RuntimeError(
        f"Failed to publish {len(pending)} records "
        "after 3 attempts"
    )


def publish_events(events):
    if not events:
        return 0

    batch_size = 100
    total_published = 0

    for start in range(0, len(events), batch_size):
        batch = events[start:start + batch_size]

        published = publish_batch(batch)
        total_published += published

    return total_published



def lambda_handler(event, context):
    validated_events = []
    traffic_timestamps = []

    # 1. Fetch traffic and weather observations.
    traffic_records = fetch_traffic()
    weather_data = fetch_weather()

    # 2. Normalize and validate traffic observations.
    for record in traffic_records:
        normalized = normalize_traffic(record)
        validate_event(normalized)

        # Keep valid traffic observations for historical
        # archiving, even when they are not fresh enough
        # to represent current road conditions.
        validated_events.append(normalized)

        observed_at = datetime.fromisoformat(
            normalized["observed_at"].replace(
                "Z", "+00:00"
            )
        )
        traffic_timestamps.append(observed_at)

    # 3. Normalize the current weather observation.
    weather_event = normalize_weather(weather_data)
    validate_event(weather_event)

    if is_event_fresh(weather_event):
        validated_events.append(weather_event)

    # 4. Publish all validated events to Kinesis.
    published_count = publish_events(validated_events)

    # 5. Advance the traffic watermark only after
    # all Kinesis publishing operations succeed.
    watermark_updated = False

    if traffic_timestamps:
        latest_timestamp = max(traffic_timestamps)

        watermark_updated = update_watermark(
            latest_timestamp
        )

    logger.info(
        "Fetched %s traffic records; "
        "published %s events; "
        "watermark updated: %s",
        len(traffic_records),
        published_count,
        watermark_updated,
    )

    return {
        "statusCode": 200,
        "body": json.dumps({
            "traffic_records_fetched": len(traffic_records),
            "validated_events": len(validated_events),
            "published_events": published_count,
            "watermark_updated": watermark_updated,
        }),
    }
