'''
This is the AWS Lambda that produces events for the streaming pipeline.
It only collects and forwards data; it keeps no state between runs.

Each time it runs (every 5 minutes once the EventBridge rule is on), it:
1. Fetches the latest NYC DOT traffic speed readings (newest first).
2. Fetches the current Manhattan weather from Open-Meteo.
   - If one source fails, the other is still published.
3. Turns each record into a standard event and checks its structure.
   - A single bad record is skipped and counted, not fatal.
   - Weather is sent only if it's fresh; traffic is always sent, and
     consumers use observed_at to decide what is "live".
4. Sends the events to Kinesis in batches of up to 500, retrying failed
   records up to 3 times.
5. Returns how many events were fetched, skipped and published.

Runs can overlap or re-send the same readings. That's fine: every event
has a deterministic event_id, and duplicates are removed downstream (step 6).
'''

import json
import logging
import os
import time
from urllib.parse import urlencode
from urllib.request import urlopen

import boto3

from event_contract import validate_event
from event_freshness import is_event_fresh
from normalize_traffic import normalize_traffic
from normalize_weather import normalize_weather


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

TRAFFIC_API = "https://data.cityofnewyork.us/resource/i4gi-tjb9.json"
WEATHER_API = "https://api.open-meteo.com/v1/forecast"

# Enough for one full city-wide snapshot of road links.
TRAFFIC_LIMIT = 500

# Kinesis PutRecords accepts at most 500 records per call.
KINESIS_BATCH_SIZE = 500
MAX_PUBLISH_ATTEMPTS = 3

KINESIS_STREAM_NAME = os.environ.get(
    "KINESIS_STREAM_NAME", "nyc-collision-traffic-weather"
)

kinesis_client = boto3.client(
    "kinesis", region_name=os.environ.get("AWS_REGION", "us-east-1")
)


def fetch_json(base_url, params):
    url = base_url + "?" + urlencode(params)

    with urlopen(url, timeout=30) as response:
        return json.load(response)


def fetch_traffic():
    # Newest readings first; overlap with the last run is removed downstream.
    params = {
        "$select": (
            "link_id,speed,travel_time,data_as_of,borough,link_points"
        ),
        "$order": "data_as_of DESC",
        "$limit": TRAFFIC_LIMIT,
    }

    return fetch_json(TRAFFIC_API, params)


def fetch_weather():
    params = {
        "latitude": 40.7831,
        "longitude": -73.9712,
        "current": (
            "temperature_2m,precipitation,rain,wind_speed_10m,weather_code"
        ),
        "timezone": "UTC",
    }

    return fetch_json(WEATHER_API, params)


def build_traffic_events(records):
    # Normalize and validate each reading; skip the bad ones.
    events = []
    skipped = 0

    for record in records:
        try:
            event = normalize_traffic(record)
            validate_event(event)
        except (KeyError, TypeError, ValueError) as error:
            skipped += 1
            logger.warning("Skipping traffic record: %s", error)
            continue

        events.append(event)

    return events, skipped


def build_weather_events(weather_data):
    # Only current weather is useful to a live dashboard.
    event = normalize_weather(weather_data)
    validate_event(event)

    if not is_event_fresh(event):
        logger.warning("Weather reading is stale; not publishing it")
        return []

    return [event]


def publish_batch(events):
    records = [
        {
            "Data": json.dumps(event).encode("utf-8"),
            "PartitionKey": f"{event['event_type']}|{event['source']}",
        }
        for event in events
    ]

    pending = records

    for attempt in range(MAX_PUBLISH_ATTEMPTS):
        response = kinesis_client.put_records(
            StreamName=KINESIS_STREAM_NAME,
            Records=pending,
        )

        # Kinesis can accept some records and reject others.
        pending = [
            record
            for record, result in zip(pending, response["Records"])
            if "ErrorCode" in result
        ]

        if not pending:
            return len(records)

        logger.warning(
            "Attempt %s: %s records failed", attempt + 1, len(pending)
        )

        if attempt < MAX_PUBLISH_ATTEMPTS - 1:
            time.sleep(2 ** attempt)

    raise RuntimeError(
        f"Failed to publish {len(pending)} records "
        f"after {MAX_PUBLISH_ATTEMPTS} attempts"
    )


def publish_events(events):
    total_published = 0

    for start in range(0, len(events), KINESIS_BATCH_SIZE):
        batch = events[start:start + KINESIS_BATCH_SIZE]
        total_published += publish_batch(batch)

    return total_published


def lambda_handler(event, context):
    events = []
    traffic_skipped = 0
    failed_sources = []

    # 1. Traffic: a feed outage shouldn't stop weather from flowing.
    try:
        traffic_events, traffic_skipped = build_traffic_events(
            fetch_traffic()
        )
        events.extend(traffic_events)
    except Exception:
        logger.exception("Traffic fetch failed")
        failed_sources.append("traffic")

    # 2. Weather: same rule the other way around.
    try:
        events.extend(build_weather_events(fetch_weather()))
    except Exception:
        logger.exception("Weather fetch failed")
        failed_sources.append("weather")

    # Nothing to do if both sources are down; fail so CloudWatch shows it.
    if len(failed_sources) == 2:
        raise RuntimeError("Both traffic and weather fetches failed")

    # 3. Publish everything to Kinesis.
    published = publish_events(events)

    summary = {
        "traffic_events": sum(
            1 for e in events if e["event_type"] == "traffic"
        ),
        "weather_events": sum(
            1 for e in events if e["event_type"] == "weather"
        ),
        "traffic_skipped": traffic_skipped,
        "published_events": published,
        "failed_sources": failed_sources,
    }

    logger.info("Producer run: %s", json.dumps(summary))

    return {"statusCode": 200, "body": json.dumps(summary)}
