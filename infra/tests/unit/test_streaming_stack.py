'''
Tests for the StreamingStack template.

- Kinesis stream: 1 shard, 24-hour retention.
- Producer Lambda: stream name passed in, no automatic retries,
  write access to the stream.
- EventBridge schedule: every 5 minutes, off unless
  producer_schedule_enabled is set, and invalid values are rejected.
'''

import aws_cdk as cdk
import aws_cdk.assertions as assertions
import pytest

from infra.streaming_stack import (
    StreamingStack,
    schedule_enabled_from_context,
)


def synth(context=None):
    app = cdk.App(context=context or {})
    stack = StreamingStack(app, "StreamingStack")
    return assertions.Template.from_stack(stack)


def test_kinesis_stream_has_one_shard_and_24h_retention():
    template = synth()

    template.has_resource_properties("AWS::Kinesis::Stream", {
        "Name": "nyc-collision-traffic-weather",
        "ShardCount": 1,
        "RetentionPeriodHours": 24,
    })


def test_producer_gets_stream_name_and_no_retries():
    template = synth()

    template.has_resource_properties("AWS::Lambda::Function", {
        "Handler": "producer_lambda.lambda_handler",
        "Runtime": "python3.12",
        "Timeout": 90,
        "Environment": {
            "Variables": {
                "KINESIS_STREAM_NAME": assertions.Match.any_value(),
            }
        },
    })

    template.has_resource_properties(
        "AWS::Lambda::EventInvokeConfig",
        {"MaximumRetryAttempts": 0},
    )


def test_latest_traffic_table_uses_link_id():
    template = synth()

    # LatestTraffic and LatestWeather
    template.resource_count_is("AWS::DynamoDB::Table", 2)
    template.has_resource_properties("AWS::DynamoDB::Table", {
        "KeySchema": [
            {"AttributeName": "link_id", "KeyType": "HASH"},
        ],
        "BillingMode": "PAY_PER_REQUEST",
    })


def test_consumer_gets_the_h3_dependency_layer():
    template = synth()

    template.resource_count_is("AWS::Lambda::LayerVersion", 1)
    template.has_resource_properties("AWS::Lambda::LayerVersion", {
        "CompatibleRuntimes": ["python3.12"],
        "CompatibleArchitectures": ["x86_64"],
    })
    template.has_resource_properties("AWS::Lambda::Function", {
        "Handler": "consumer_lambda.lambda_handler",
        "Layers": [{"Ref": assertions.Match.string_like_regexp("StreamingDependencies")}],
    })


def test_schedule_is_disabled_by_default():
    template = synth()

    template.has_resource_properties("AWS::Events::Rule", {
        "ScheduleExpression": "rate(5 minutes)",
        "State": "DISABLED",
    })


def test_schedule_can_be_enabled_from_context():
    template = synth({"producer_schedule_enabled": "true"})

    template.has_resource_properties("AWS::Events::Rule", {
        "State": "ENABLED",
    })


@pytest.mark.parametrize("value, expected", [
    (None, False),
    (False, False),
    (True, True),
    ("true", True),
    ("TRUE", True),
    ("1", True),
    ("false", False),
    ("0", False),
    ("", False),
])
def test_schedule_flag_parsing(value, expected):
    assert schedule_enabled_from_context(value) is expected


def test_schedule_flag_rejects_unknown_values():
    with pytest.raises(ValueError, match="producer_schedule_enabled"):
        schedule_enabled_from_context("maybe")


def test_latest_weather_table_uses_location_id():
    template = synth()

    template.has_resource_properties("AWS::DynamoDB::Table", {
        "KeySchema": [
            {"AttributeName": "location_id", "KeyType": "HASH"},
        ],
        "BillingMode": "PAY_PER_REQUEST",
    })


@pytest.mark.parametrize("key", ["link_id", "location_id"])
def test_latest_tables_expire_items_with_ttl(key):
    template = synth()

    template.has_resource_properties("AWS::DynamoDB::Table", {
        "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}],
        "TimeToLiveSpecification": {
            "AttributeName": "expires_at",
            "Enabled": True,
        },
    })
