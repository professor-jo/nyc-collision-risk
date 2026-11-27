import base64
import json
from decimal import Decimal
from unittest.mock import Mock, patch

import pytest

import consumer_lambda
from normalize_weather import normalize_weather


# Same shape as the Open-Meteo response the producer fetches.
OPEN_METEO_RESPONSE = {
    "latitude": 40.78,
    "longitude": -73.97,
    "current": {
        "time": "2026-11-27T01:00",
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
    event = normalize_weather(OPEN_METEO_RESPONSE)

    result = consumer_lambda.lambda_handler(kinesis_batch(event), None)

    assert result == {"batchItemFailures": []}

    weather_table.put_item.assert_called_once()
    item = weather_table.put_item.call_args.kwargs["Item"]

    assert item["location_id"] == "manhattan"
    assert item["event_id"] == event["event_id"]
    assert item["observed_at"] == "2026-11-27T01:00:00.000000+00:00"
    assert item["temperature_c"] == Decimal("8.0")
    assert item["weather_code"] == Decimal("0")
    # 24 hours after the reading: 2026-11-28T01:00:00Z
    assert item["expires_at"] == 1795827600
