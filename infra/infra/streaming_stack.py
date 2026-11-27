'''
CDK stack for the real-time streaming pipeline (traffic + weather events).

What it does:
1. Creates a Kinesis stream called "nyc-collision-traffic-weather".
   - 1 shard, keeps records for 24 hours, deleted with the stack.
2. Packages the streaming/ folder and deploys it as the producer Lambda.
   - Runs producer_lambda.lambda_handler on Python 3.12.
   - 90-second timeout, 256 MB memory.
   - Gets the stream name via the KINESIS_STREAM_NAME env variable.
   - No automatic retries: the next scheduled run replaces a failed one.
3. Lets the producer Lambda write records to the stream.
4. Deploys the consumer Lambda with a layer holding h3, which the
   Lambda runtime doesn't include (built by scripts/build_streaming_layer.sh).
5. Adds an EventBridge rule that runs the producer every 5 minutes.
   - Off by default. Turn it on with:
     cdk deploy StreamingStack -c producer_schedule_enabled=true
'''

from pathlib import Path

from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
    aws_events as events,
    aws_events_targets as targets,
    aws_kinesis as kinesis,
    aws_lambda as lambda_,
    aws_lambda_event_sources as event_sources,
    aws_dynamodb as dynamodb,
)
from constructs import Construct


# The streaming/ folder holds the producer code.
STREAMING_DIR = Path(__file__).resolve().parents[2] / "streaming"

# Third-party dependencies (h3) for the consumer, built by
# scripts/build_streaming_layer.sh before every synth, diff and deploy.
STREAMING_LAYER_DIR = Path(__file__).resolve().parents[2] / "streaming_layer"

PRODUCER_SCHEDULE_MINUTES = 5


def schedule_enabled_from_context(value):
    # CDK context from -c arrives as a string; cdk.json may give a bool.
    if value is None:
        return False

    if isinstance(value, bool):
        return value

    text = str(value).strip().lower()

    if text in ("true", "1", "yes"):
        return True

    if text in ("false", "0", "no", ""):
        return False

    raise ValueError(
        "producer_schedule_enabled must be true or false, "
        f"got {value!r}"
    )


class StreamingStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        schedule_enabled = schedule_enabled_from_context(
            self.node.try_get_context("producer_schedule_enabled")
        )

        self.traffic_weather_stream = kinesis.Stream(
            self,
            "TrafficWeatherStream",
            stream_name="nyc-collision-traffic-weather",
            shard_count=1,
            retention_period=Duration.hours(24),
            removal_policy=RemovalPolicy.DESTROY,
        )

        # Deploy the producer code to AWS Lambda.
        self.producer_lambda = lambda_.Function(
            self,
            "TrafficWeatherProducer",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="producer_lambda.lambda_handler",
            code=lambda_.Code.from_asset(
                str(STREAMING_DIR),
                # Ship only runtime code, not test scripts or caches.
                exclude=["test_*.py", "__pycache__", "*.json"],
            ),
            timeout=Duration.seconds(90),
            memory_size=256,
            # A retried poll would only re-send the same readings late.
            retry_attempts=0,
            environment={
                "KINESIS_STREAM_NAME":
                    self.traffic_weather_stream.stream_name,
            },
        )

        # Allow the producer to publish records to Kinesis.
        self.traffic_weather_stream.grant_write(self.producer_lambda)

        self.latest_traffic_table = dynamodb.Table(
            self,
            "LatestTraffic",
            partition_key=dynamodb.Attribute(
                name="link_id",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            # The consumer sets expires_at to 24 hours after each reading.
            time_to_live_attribute="expires_at",
        )

        self.latest_weather_table = dynamodb.Table(
            self,
            "LatestWeather",
            partition_key=dynamodb.Attribute(
                name="location_id",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            # The consumer sets expires_at to 24 hours after each reading.
            time_to_live_attribute="expires_at",
        )

        # The consumer imports h3, which the Lambda runtime doesn't include.
        self.streaming_dependencies_layer = lambda_.LayerVersion(
            self,
            "StreamingDependencies",
            code=lambda_.Code.from_asset(str(STREAMING_LAYER_DIR)),
            compatible_runtimes=[lambda_.Runtime.PYTHON_3_12],
            compatible_architectures=[lambda_.Architecture.X86_64],
            description="h3 for the streaming consumer Lambda",
        )

        self.consumer_lambda = lambda_.Function(
            self,
            "TrafficWeatherConsumer",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="consumer_lambda.lambda_handler",
            code=lambda_.Code.from_asset(
                str(STREAMING_DIR),
                exclude=["test_*.py", "__pycache__", "*.json"],
            ),
            timeout=Duration.seconds(30),
            memory_size=256,
            layers=[self.streaming_dependencies_layer],
            environment={
                "LATEST_TRAFFIC_TABLE_NAME": self.latest_traffic_table.table_name,
                "LATEST_WEATHER_TABLE_NAME": self.latest_weather_table.table_name,
            },
        )

        self.latest_traffic_table.grant_write_data(self.consumer_lambda)

        self.latest_weather_table.grant_write_data(self.consumer_lambda)

        self.consumer_lambda.add_event_source(
            event_sources.KinesisEventSource(
                self.traffic_weather_stream,
                starting_position=lambda_.StartingPosition.LATEST,
                batch_size=100,
                enabled=True,
                report_batch_item_failures=True,
            )
        )

        # Run the producer every 5 minutes (off unless enabled).
        self.producer_schedule = events.Rule(
            self,
            "TrafficWeatherProducerSchedule",
            schedule=events.Schedule.rate(
                Duration.minutes(PRODUCER_SCHEDULE_MINUTES)
            ),
            enabled=schedule_enabled,
            description=(
                "Poll NYC traffic and weather APIs every "
                f"{PRODUCER_SCHEDULE_MINUTES} minutes"
            ),
        )

        self.producer_schedule.add_target(
            targets.LambdaFunction(self.producer_lambda)
        )
