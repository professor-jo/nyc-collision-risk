'''
Tests weather ingestion (P6.1).

- The API request asks for the right point, dates, variables and UTC hours.
- A response whose lists don't line up with `time` fails the run.
- Daily runs write weather/incremental/ingestion_date=<today>/<borough>.json
  for the last 10 days, and a rerun overwrites the same files.
- Backfills write weather/backfill/<start>_<end>/<borough>.json and reject
  bad ranges before calling the API.

HTTP is mocked, and S3 is moto's in-memory fake.
'''

import json
import os
from datetime import date
from unittest.mock import Mock, patch

import boto3
import pytest
from moto import mock_aws

from ingestion.weather import fetch_weather as fw
from ingestion.weather import weather_handler as wh

TODAY = date(2026, 12, 22)


def make_payload(hours=3, latitude=40.8084, longitude=-74.0199):
    times = [f"2026-12-22T{h:02d}:00" for h in range(hours)]
    hourly = {"time": times}
    for variable in fw.HOURLY_VARIABLES:
        hourly[variable] = [0.0] * hours
    return {
        "latitude": latitude,
        "longitude": longitude,
        "timezone": "GMT",
        "hourly": hourly,
    }


def mock_session(payload, status_code=200):
    session = Mock()
    session.get.return_value.status_code = status_code
    session.get.return_value.json.return_value = payload
    session.get.return_value.text = json.dumps(payload)
    return session


# ---- fetch_weather -------------------------------------------------------

def test_request_parameters():
    session = mock_session(make_payload())

    fw.fetch_weather(40.7831, -73.9712, "2023-01-01", "2023-12-31", session=session)

    call = session.get.call_args
    assert call.args[0] == fw.ARCHIVE_URL
    assert call.kwargs["params"] == {
        "latitude": 40.7831,
        "longitude": -73.9712,
        "start_date": "2023-01-01",
        "end_date": "2023-12-31",
        "hourly": ",".join(fw.HOURLY_VARIABLES),
        "timezone": "GMT",
    }


def test_returns_response_unchanged():
    payload = make_payload()

    assert fw.fetch_weather(0, 0, "2026-12-22", "2026-12-22",
                            session=mock_session(payload)) == payload


def test_list_length_mismatch_raises():
    payload = make_payload(hours=3)
    payload["hourly"]["rain"] = [0.0, 0.0]

    with pytest.raises(fw.WeatherResponseError, match="rain has 2 values but time has 3"):
        fw.fetch_weather(0, 0, "2026-12-22", "2026-12-22",
                         session=mock_session(payload))


def test_missing_variable_raises():
    payload = make_payload()
    del payload["hourly"]["snowfall"]

    with pytest.raises(fw.WeatherResponseError, match="missing snowfall"):
        fw.fetch_weather(0, 0, "2026-12-22", "2026-12-22",
                         session=mock_session(payload))


def test_api_400_raises_with_reason():
    payload = {"error": True, "reason": "Parameter 'end_date' is out of allowed range"}

    with pytest.raises(fw.WeatherResponseError, match="out of allowed range"):
        fw.fetch_weather(0, 0, "2026-12-22", "2027-01-01",
                         session=mock_session(payload, status_code=400))


# ---- handler -------------------------------------------------------------

@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=os.environ["BRONZE_BUCKET"])
        yield client


@pytest.fixture
def fake_fetch():
    with patch.object(wh, "fetch_weather", return_value=make_payload()) as fetch, \
         patch.object(wh, "utc_today", return_value=TODAY):
        yield fetch


def read(s3, key):
    body = s3.get_object(Bucket=os.environ["BRONZE_BUCKET"], Key=key)["Body"]
    return json.loads(body.read())


def list_keys(s3):
    objects = s3.list_objects_v2(Bucket=os.environ["BRONZE_BUCKET"])
    return sorted(o["Key"] for o in objects.get("Contents", []))


def test_daily_writes_one_file_per_borough(s3, fake_fetch):
    result = wh.lambda_handler({"mode": "daily"}, None)

    assert list_keys(s3) == sorted(
        f"weather/incremental/ingestion_date=2026-12-22/{b}.json"
        for b in fw.BOROUGH_POINTS
    )
    assert result["start"] == "2026-12-13"
    assert result["end"] == "2026-12-22"

    # Every borough is fetched for the same 10-day window.
    for call in fake_fetch.call_args_list:
        assert call.args[2:] == ("2026-12-13", "2026-12-22")


def test_default_mode_is_daily(s3, fake_fetch):
    assert wh.lambda_handler({}, None)["mode"] == "daily"


def test_file_keeps_raw_response_and_metadata(s3, fake_fetch):
    wh.lambda_handler({"mode": "daily"}, None)

    record = read(s3, "weather/incremental/ingestion_date=2026-12-22/queens.json")
    assert record["borough"] == "queens"
    assert (record["requested_latitude"], record["requested_longitude"]) == \
        fw.BOROUGH_POINTS["queens"]
    assert record["fetched_at"].startswith("20")
    assert record["response"] == make_payload()


def test_daily_rerun_overwrites(s3, fake_fetch):
    wh.lambda_handler({"mode": "daily"}, None)

    fake_fetch.return_value = make_payload(hours=5)
    wh.lambda_handler({"mode": "daily"}, None)

    assert len(list_keys(s3)) == len(fw.BOROUGH_POINTS)
    record = read(s3, "weather/incremental/ingestion_date=2026-12-22/bronx.json")
    assert len(record["response"]["hourly"]["time"]) == 5


def test_backfill_key_layout(s3, fake_fetch):
    result = wh.lambda_handler(
        {"mode": "backfill", "start": "2023-01-01", "end": "2023-12-31"}, None
    )

    assert list_keys(s3) == sorted(
        f"weather/backfill/2023-01-01_2023-12-31/{b}.json"
        for b in fw.BOROUGH_POINTS
    )
    assert result["files"] == [
        f"weather/backfill/2023-01-01_2023-12-31/{b}.json"
        for b in fw.BOROUGH_POINTS
    ]


@pytest.mark.parametrize("event, message", [
    ({"mode": "backfill", "start": "2023-01-01"}, "missing 'end'"),
    ({"mode": "backfill", "start": "2023-02-01", "end": "2023-01-01"}, "after end"),
    ({"mode": "backfill", "start": "2026-12-01", "end": "2026-12-23"}, "after today"),
    ({"mode": "backfill", "start": "2023-01-01", "end": "2024-01-02"}, "split it"),
    ({"mode": "hourly"}, "Unknown mode"),
])
def test_bad_events_fail_before_fetching(s3, fake_fetch, event, message):
    with pytest.raises(ValueError, match=message):
        wh.lambda_handler(event, None)

    fake_fetch.assert_not_called()
    assert list_keys(s3) == []
