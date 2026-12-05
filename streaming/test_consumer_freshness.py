
import base64
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import consumer_lambda


def make_kinesis_event(event):
    encoded = base64.b64encode(
        json.dumps(event).encode("utf-8")
    ).decode("ascii")

    return {
        "Records": [
            {
                "kinesis": {
                    "data": encoded,
                    "sequenceNumber": "1",
                }
            }
        ]
    }


def test_stale_traffic_is_not_written():
    # Past the 3-hour traffic limit.
    old_time = datetime.now(timezone.utc) - timedelta(hours=4)

    traffic_event = {
        "event_id": "test-stale-traffic",
        "event_type": "traffic",
        "observed_at": old_time.isoformat(),
        "location": {
            "link_id": "12345",
            "link_points": "40.7,-73.9",
        },
        "measurements": {
            "speed_mph": 25,
            "travel_time_seconds": 100,
        },
    }

    fake_table = Mock()
    consumer_lambda.latest_traffic_table = fake_table

    result = consumer_lambda.lambda_handler(
        make_kinesis_event(traffic_event),
        None,
    )

    assert result == {"batchItemFailures": []}
    fake_table.put_item.assert_not_called()


def test_fresh_traffic_is_written():
    fresh_time = datetime.now(timezone.utc) - timedelta(minutes=5)

    traffic_event = {
        "event_id": "test-fresh-traffic",
        "event_type": "traffic",
        "observed_at": fresh_time.isoformat(),
        "location": {
            "link_id": "12345",
            "link_points": "40.7,-73.9",
        },
        "measurements": {
            "speed_mph": 25,
            "travel_time_seconds": 100,
        },
    }

    fake_table = Mock()
    consumer_lambda.latest_traffic_table = fake_table

    result = consumer_lambda.lambda_handler(
        make_kinesis_event(traffic_event),
        None,
    )

    assert result == {"batchItemFailures": []}
    fake_table.put_item.assert_called_once()


def test_typical_nyc_dot_lag_is_still_written():
    # NYC DOT readings usually arrive 95-114 minutes after observation.
    lagged_time = datetime.now(timezone.utc) - timedelta(minutes=100)

    traffic_event = {
        "event_id": "test-lagged-traffic",
        "event_type": "traffic",
        "observed_at": lagged_time.isoformat(),
        "location": {
            "link_id": "12345",
            "link_points": "40.7,-73.9",
        },
        "measurements": {
            "speed_mph": 25,
            "travel_time_seconds": 100,
        },
    }

    fake_table = Mock()
    consumer_lambda.latest_traffic_table = fake_table

    result = consumer_lambda.lambda_handler(
        make_kinesis_event(traffic_event),
        None,
    )

    assert result == {"batchItemFailures": []}
    fake_table.put_item.assert_called_once()
