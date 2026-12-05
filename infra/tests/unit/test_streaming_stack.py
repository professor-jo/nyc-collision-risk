'''
Tests for the StreamingStack template.

- Kinesis stream: 1 shard, 24-hour retention.
- Producer Lambda: stream name passed in, no automatic retries,
  write access to the stream.
- EventBridge schedule: every 5 minutes, off unless
  producer_schedule_enabled is set, and invalid values are rejected.
- streaming_enabled switch: off by default, which keeps only the
  DynamoDB tables and the Glue table and drops the paid Kinesis shard.
- CloudWatch alarms: consumer errors and lag, Firehose S3 delivery and
  Parquet conversion failures, all emailed through InfraStack's topic
  and quiet when no data flows.
'''

import aws_cdk as cdk
import aws_cdk.assertions as assertions
import pytest

from infra.streaming_stack import (
    StreamingStack,
    schedule_enabled_from_context,
)


def synth(context=None, streaming_enabled=True):
    # Most tests check the full pipeline, so streaming is on unless a
    # test turns it off.
    full_context = {"streaming_enabled": streaming_enabled, **(context or {})}
    app = cdk.App(context=full_context)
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


def find_alarm(template, namespace, metric_name):
    alarms = template.find_resources("AWS::CloudWatch::Alarm", {
        "Properties": {"Namespace": namespace, "MetricName": metric_name},
    })
    assert len(alarms) == 1
    return next(iter(alarms.values()))["Properties"]


def test_consumer_lag_alarm_fires_after_two_minutes_over_five_minutes():
    alarm = find_alarm(synth(), "AWS/Lambda", "IteratorAge")

    assert alarm["Statistic"] == "Maximum"
    assert alarm["Period"] == 60
    assert alarm["Threshold"] == 300_000
    assert alarm["ComparisonOperator"] == "GreaterThanThreshold"
    assert alarm["EvaluationPeriods"] == 2
    assert alarm["DatapointsToAlarm"] == 2
    [dimension] = alarm["Dimensions"]
    assert dimension["Name"] == "FunctionName"
    assert dimension["Value"]["Ref"].startswith("TrafficWeatherConsumer")


def test_firehose_delivery_alarm_needs_a_failed_window_with_no_success():
    alarm = find_alarm(synth(), "AWS/Firehose", "DeliveryToS3.Success")

    assert alarm["Statistic"] == "Maximum"
    assert alarm["Period"] == 900
    assert alarm["Threshold"] == 1
    assert alarm["ComparisonOperator"] == "LessThanThreshold"
    assert alarm["EvaluationPeriods"] == 1
    assert alarm["Dimensions"] == [{
        "Name": "DeliveryStreamName",
        "Value": "nyc-collision-traffic-weather-archive",
    }]


def test_firehose_conversion_alarm_fires_on_any_failed_record():
    alarm = find_alarm(synth(), "AWS/Firehose", "FailedConversion.Records")

    assert alarm["Statistic"] == "Sum"
    assert alarm["Period"] == 300
    assert alarm["Threshold"] == 1
    assert alarm["ComparisonOperator"] == "GreaterThanOrEqualToThreshold"


def test_every_streaming_alarm_emails_the_infra_alert_topic():
    template = synth()
    alarms = template.find_resources("AWS::CloudWatch::Alarm")

    assert len(alarms) == 4
    for alarm in alarms.values():
        properties = alarm["Properties"]
        assert properties["TreatMissingData"] == "notBreaching"
        assert properties["AlarmActions"] == [
            {"Fn::ImportValue": "NycCollisionAlertTopicArn"}
        ]


def test_streaming_is_off_by_default_and_keeps_only_free_resources():
    app = cdk.App()
    template = assertions.Template.from_stack(
        StreamingStack(app, "StreamingStack")
    )

    template.resource_count_is("AWS::DynamoDB::Table", 2)
    template.resource_count_is("AWS::Glue::Table", 1)
    for paid_or_unused in [
        "AWS::Kinesis::Stream",
        "AWS::KinesisFirehose::DeliveryStream",
        "AWS::Lambda::Function",
        "AWS::Lambda::EventSourceMapping",
        "AWS::Events::Rule",
        "AWS::CloudWatch::Alarm",
    ]:
        template.resource_count_is(paid_or_unused, 0)


def test_tables_keep_their_logical_ids_when_streaming_is_toggled():
    # Same logical IDs on and off, so toggling never replaces the tables.
    def table_ids(enabled):
        template = synth(streaming_enabled=enabled)
        return set(template.find_resources("AWS::DynamoDB::Table"))

    assert table_ids(True) == table_ids(False)


def test_schedule_without_streaming_is_rejected():
    with pytest.raises(ValueError, match="needs streaming_enabled=true"):
        synth({"producer_schedule_enabled": "true"}, streaming_enabled=False)
