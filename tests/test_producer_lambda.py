'''
Tests for the streaming producer Lambda.

- Traffic and weather events are both published.
- One failing source doesn't stop the other; both failing raises.
- Bad traffic records are skipped and counted.
- Stale weather isn't published.
- Kinesis records that fail are retried, and persistent failures raise.

The APIs and Kinesis are mocked, so nothing here touches the network or AWS.
'''

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

# The producer imports its helpers as top-level modules, like Lambda does.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streaming"))

import producer_lambda  # noqa: E402


def traffic_record(link_id="4616325", data_as_of="2026-11-19T10:58:04.000"):
    return {
        "link_id": link_id,
        "speed": "21.5",
        "travel_time": "180",
        "data_as_of": data_as_of,
        "borough": "Manhattan",
        "link_points": "40.7,-73.9 40.71,-73.91",
    }


def weather_payload(time_text=None):
    if time_text is None:
        time_text = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M")

    return {
        "latitude": 40.78,
        "longitude": -73.97,
        "current": {
            "time": time_text,
            "temperature_2m": 8.0,
            "precipitation": 0.0,
            "rain": 0.0,
            "wind_speed_10m": 10.0,
            "weather_code": 1,
        },
    }


def body(result):
    return json.loads(result["body"])


@pytest.fixture
def kinesis():
    with patch.object(producer_lambda, "kinesis_client") as client:
        client.put_records.side_effect = lambda StreamName, Records: {
            "Records": [{"SequenceNumber": "1"} for _ in Records]
        }
        yield client


def run_handler(traffic, weather):
    with patch.object(producer_lambda, "fetch_traffic", traffic), \
         patch.object(producer_lambda, "fetch_weather", weather):
        return producer_lambda.lambda_handler({}, None)


def test_publishes_traffic_and_weather(kinesis):
    result = run_handler(
        lambda: [traffic_record("1"), traffic_record("2")],
        weather_payload,
    )

    summary = body(result)
    assert summary["traffic_events"] == 2
    assert summary["weather_events"] == 1
    assert summary["published_events"] == 3
    assert summary["failed_sources"] == []

    records = kinesis.put_records.call_args.kwargs["Records"]
    keys = {r["PartitionKey"] for r in records}
    assert keys == {"traffic|nyc_dot", "weather|open_meteo"}


def test_traffic_failure_still_publishes_weather(kinesis):
    def broken():
        raise OSError("feed down")

    summary = body(run_handler(broken, weather_payload))

    assert summary["failed_sources"] == ["traffic"]
    assert summary["published_events"] == 1


def test_weather_failure_still_publishes_traffic(kinesis):
    def broken():
        raise OSError("api down")

    summary = body(run_handler(lambda: [traffic_record()], broken))

    assert summary["failed_sources"] == ["weather"]
    assert summary["published_events"] == 1


def test_both_sources_failing_raises(kinesis):
    def broken():
        raise OSError("down")

    with pytest.raises(RuntimeError, match="Both"):
        run_handler(broken, broken)

    kinesis.put_records.assert_not_called()


def test_bad_traffic_records_are_skipped(kinesis):
    bad = {"link_id": "9"}  # missing data_as_of

    summary = body(run_handler(
        lambda: [traffic_record(), bad], weather_payload
    ))

    assert summary["traffic_events"] == 1
    assert summary["traffic_skipped"] == 1


def test_stale_weather_is_not_published(kinesis):
    summary = body(run_handler(
        lambda: [], lambda: weather_payload("2020-01-01T00:00")
    ))

    assert summary["weather_events"] == 0
    assert summary["published_events"] == 0


def test_failed_kinesis_records_are_retried(kinesis):
    responses = [
        {"Records": [{"ErrorCode": "ProvisionedThroughputExceededException"}]},
        {"Records": [{"SequenceNumber": "1"}]},
    ]
    kinesis.put_records.side_effect = lambda **_: responses.pop(0)

    with patch.object(producer_lambda.time, "sleep"):
        published = producer_lambda.publish_events(
            [producer_lambda.normalize_traffic(traffic_record())]
        )

    assert published == 1
    assert kinesis.put_records.call_count == 2


def test_persistent_kinesis_failure_raises(kinesis):
    kinesis.put_records.side_effect = lambda **_: {
        "Records": [{"ErrorCode": "InternalFailure"}]
    }

    with patch.object(producer_lambda.time, "sleep"), \
         pytest.raises(RuntimeError, match="after 3 attempts"):
        producer_lambda.publish_events(
            [producer_lambda.normalize_traffic(traffic_record())]
        )
