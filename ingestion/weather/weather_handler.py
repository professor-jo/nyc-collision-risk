'''
P6.1: Lambda entry point for weather ingestion into Bronze.

Two modes:
    daily    -> re-fetch the last DAILY_WINDOW_DAYS days (ending today, UTC)
                for every borough and write them under
                weather/incremental/ingestion_date=<today>/<borough>.json.
                The archive revises recent days, so each run overwrites
                the window and Silver keeps the latest fetch per hour.
                Rerunning on the same day overwrites the same files.
    backfill -> {"mode": "backfill", "start": "YYYY-MM-DD", "end": "YYYY-MM-DD"}
                writes weather/backfill/<start>_<end>/<borough>.json.
                One request per borough, so keep each range to about a year.

Each file holds the raw API response unchanged under "response", plus the
borough, the requested point and when it was fetched.
'''

import json
import os
from datetime import date, datetime, timedelta, timezone

import boto3

from ingestion.weather.fetch_weather import BOROUGH_POINTS, fetch_weather

# Days re-fetched by each daily run, today included.
DAILY_WINDOW_DAYS = 10

# Longest range one backfill invoke accepts: a leap year.
MAX_BACKFILL_DAYS = 366

WEATHER_PREFIX = "weather"


def utc_today():
    return datetime.now(timezone.utc).date()


def daily_window(today):
    '''Inclusive (start, end) dates covering the last DAILY_WINDOW_DAYS days.'''
    return today - timedelta(days=DAILY_WINDOW_DAYS - 1), today


def incremental_key(ingestion_date, borough):
    return (
        f"{WEATHER_PREFIX}/incremental/"
        f"ingestion_date={ingestion_date.isoformat()}/{borough}.json"
    )


def backfill_key(start, end, borough):
    return (
        f"{WEATHER_PREFIX}/backfill/"
        f"{start.isoformat()}_{end.isoformat()}/{borough}.json"
    )


def parse_backfill_range(event, today):
    '''Validate the backfill dates and return them as (start, end).'''
    try:
        start = date.fromisoformat(event["start"])
        end = date.fromisoformat(event["end"])
    except KeyError as error:
        raise ValueError(f"Backfill needs 'start' and 'end': missing {error}")

    if start > end:
        raise ValueError(f"Backfill start {start} is after end {end}")
    if end > today:
        raise ValueError(f"Backfill end {end} is after today ({today}, UTC)")
    if (end - start).days + 1 > MAX_BACKFILL_DAYS:
        raise ValueError(
            f"Backfill covers {(end - start).days + 1} days; "
            f"split it into ranges of at most {MAX_BACKFILL_DAYS}"
        )
    return start, end


def build_record(payload, borough, latitude, longitude, fetched_at):
    return {
        "borough": borough,
        "requested_latitude": latitude,
        "requested_longitude": longitude,
        "fetched_at": fetched_at,
        "response": payload,
    }


def write_weather(start, end, key_for_borough):
    '''Fetch every borough for the range and overwrite its Bronze file.'''
    bucket = os.environ["BRONZE_BUCKET"]
    s3 = boto3.client("s3")

    keys = []
    for borough, (latitude, longitude) in BOROUGH_POINTS.items():
        payload = fetch_weather(
            latitude, longitude, start.isoformat(), end.isoformat()
        )
        fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        record = build_record(payload, borough, latitude, longitude, fetched_at)

        key = key_for_borough(borough)
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(record).encode("utf-8"),
            ContentType="application/json",
        )
        print(
            f"Wrote {len(payload['hourly']['time'])} hours for {borough} "
            f"to s3://{bucket}/{key}"
        )
        keys.append(key)

    return keys


def lambda_handler(event, context):
    event = event or {}
    mode = event.get("mode", "daily")
    today = utc_today()

    if mode == "daily":
        start, end = daily_window(today)
        keys = write_weather(
            start, end, lambda borough: incremental_key(today, borough)
        )
    elif mode == "backfill":
        start, end = parse_backfill_range(event, today)
        keys = write_weather(
            start, end, lambda borough: backfill_key(start, end, borough)
        )
    else:
        raise ValueError(f"Unknown mode {mode!r}: use 'daily' or 'backfill'")

    return {
        "statusCode": 200,
        "mode": mode,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "files": keys,
    }
