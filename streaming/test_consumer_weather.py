import base64
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import Mock, patch

import pytest

import consumer_lambda
from normalize_weather import normalize_weather


def open_meteo_response(observed):
    # Same shape as the Open-Meteo response the producer fetches.
    # Open-Meteo reports minutes only, in UTC, without a time zone.
    return {
        "latitude": 40.78,
        "longitude": -73.97,
        "current": {
            "time": observed.strftime("%Y-%m-%dT%H:%M"),
            "temperature_2m": 8.0,
            "precipitation": 0.0,
            "rain": 0.0,
            "wind_speed_10m": 6.0,
            "weather_code": 0,
        },
    }


def kinesis_batch(event):
    data = base64.b64encode(json.dumps(event).encode("utf-8")).decode("ascii")
    return {
        "Records": [
            {"kinesis": {"data": data, "sequenceNumber": "1"}},
        ]
    }


@pytest.fixture
def weather_table():
    table = Mock()
    resource = Mock()
    resource.Table.return_value = table

    # Reset the warm-container caches so each test starts cold.
    consumer_lambda.latest_traffic_table = None
    consumer_lambda.latest_weather_table = None

    with patch.dict("os.environ", {"LATEST_WEATHER_TABLE_NAME": "test-weather"}), \
         patch.object(consumer_lambda.boto3, "resource", return_value=resource):
        yield table


def test_weather_record_is_written_to_the_weather_table(weather_table):
    # Recent enough to pass the consumer's freshness check.
    observed = (
        datetime.now(timezone.utc) - timedelta(minutes=10)
    ).replace(second=0, microsecond=0)
    event = normalize_weather(open_meteo_response(observed))

    result = consumer_lambda.lambda_handler(kinesis_batch(event), None)

    assert result == {"batchItemFailures": []}

    weather_table.put_item.assert_called_once()
    item = weather_table.put_item.call_args.kwargs["Item"]

    assert item["location_id"] == "manhattan"
    assert item["event_id"] == event["event_id"]
    assert item["observed_at"] == observed.isoformat(timespec="microseconds")
    assert item["temperature_c"] == Decimal("8.0")
    assert item["weather_code"] == Decimal("0")
    # DynamoDB TTL: 24 hours after the reading.
    assert item["expires_at"] == int((observed + timedelta(hours=24)).timestamp())


def test_stale_weather_record_is_skipped(weather_table):
    # Older than the 45-minute weather freshness limit.
    observed = (
        datetime.now(timezone.utc) - timedelta(hours=2)
    ).replace(second=0, microsecond=0)
    event = normalize_weather(open_meteo_response(observed))

    result = consumer_lambda.lambda_handler(kinesis_batch(event), None)

    assert result == {"batchItemFailures": []}
    weather_table.put_item.assert_not_called()
