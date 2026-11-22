'''
This is the AWS Lambda that produces events for the streaming pipeline.

Each time it runs, it:
1. Fetches the 100 latest NYC DOT traffic speed records and the current
   Manhattan weather from Open-Meteo.
2. Turns each record into a standard event with normalize_traffic() and
   normalize_weather(), and checks its structure with validate_event().
3. Keeps only fresh events, using is_event_fresh(), so stale readings
   aren't sent.
4. Sends the events to the Kinesis stream created in
   infra/infra/streaming_stack.py, partitioned by event type and source,
   and raises an error if Kinesis rejects any record.
5. Returns how many traffic records were fetched and how many events
   passed validation and were published.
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
    params = {
        "$select": (
            "link_id,speed,travel_time,"
            "data_as_of,borough,link_points"
        ),
        "$order": "data_as_of DESC",
        "$limit": 100,
    }

    return fetch_json(TRAFFIC_API, params)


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




def publish_events(events):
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


def lambda_handler(event, context):
    validated_events = []

    # Retrieve raw observations from both APIs.
    traffic_records = fetch_traffic()
    weather_data = fetch_weather()

    # Normalize and validate traffic records.
    for record in traffic_records:
        normalized = normalize_traffic(record)

        validate_event(normalized)

        if is_event_fresh(normalized):
            validated_events.append(normalized)

    # Normalize and validate the weather observation.
    weather_event = normalize_weather(weather_data)

    validate_event(weather_event)

    if is_event_fresh(weather_event):
        validated_events.append(weather_event)

    published_count = publish_events(validated_events)

    logger.info(
        "Published %s events to Kinesis",
        published_count,
    )

    return {
        "statusCode": 200,
        "body": json.dumps({
            "traffic_records_fetched": len(traffic_records),
            "validated_events": len(validated_events),
            "published_events": published_count,
        }),
    }
