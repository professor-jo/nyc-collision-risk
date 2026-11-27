from decimal import Decimal
from unittest.mock import Mock

import pytest
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError

from consumer_lambda import write_latest_traffic


@pytest.fixture
def traffic_event():
    return {
        "event_id": "test-event",
        "observed_at": "2026-11-27T01:02:03Z",
        "location": {"link_id": "12345", "h3_res9": None},
        "measurements": {"speed_mph": 21.5},
    }


def test_writes_latest_traffic(traffic_event):
    table = Mock()
    timestamp = "2026-11-27T01:02:03.000000+00:00"

    assert write_latest_traffic(table, traffic_event) is True

    table.put_item.assert_called_once_with(
        Item={
            "link_id": "12345",
            "event_id": "test-event",
            "observed_at": timestamp,
            "h3_res9": None,
            # 24 hours after the reading: 2026-11-28T01:02:03Z
            "expires_at": 1795827723,
            "speed_mph": Decimal("21.5"),
        },
        ConditionExpression=(
            Attr("observed_at").not_exists()
            | Attr("observed_at").lt(timestamp)
        ),
    )


def test_skips_when_dynamodb_rejects_the_condition(traffic_event):
    table = Mock()
    table.put_item.side_effect = ClientError(
        {"Error": {"Code": "ConditionalCheckFailedException"}},
        "PutItem",
    )

    assert write_latest_traffic(table, traffic_event) is False


def test_propagates_other_dynamodb_errors(traffic_event):
    table = Mock()
    table.put_item.side_effect = ClientError(
        {"Error": {"Code": "ProvisionedThroughputExceededException"}},
        "PutItem",
    )

    with pytest.raises(ClientError, match="ProvisionedThroughputExceededException"):
        write_latest_traffic(table, traffic_event)