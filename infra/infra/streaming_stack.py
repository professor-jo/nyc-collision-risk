'''
CDK stack for the real-time streaming pipeline (traffic + weather events).

What it does:
1. Creates a Kinesis stream called "nyc-collision-traffic-weather".
   - 1 shard, keeps records for 24 hours, deleted with the stack.
2. Packages the streaming/ folder and deploys it as the producer Lambda.
   - Runs producer_lambda.lambda_handler on Python 3.12.
   - 90-second timeout, 256 MB memory.
   - Gets the stream name via the KINESIS_STREAM_NAME env variable.
3. Lets the producer Lambda write records to the stream.
4. Adds an EventBridge rule that runs the producer lambda every 5 minutes.
   - Created DISABLED, so nothing runs until it's turned on on purpose.
5. Creates a DynamoDB table that stores the producer's watermark
   (how far it has already polled), keyed by source_id.
   - Pay-per-request billing, so it costs almost nothing when idle.
   - RETAINED if the stack is deleted, so polling progress isn't lost.
6. Lets the producer Lambda read/update the table and passes it the
   table name via the WATERMARK_TABLE env variable.
'''

from aws_cdk import (
    Stack,
    aws_kinesis as kinesis,
    Duration,
    RemovalPolicy,
    aws_lambda as lambda_,
    aws_logs as logs,
    aws_events as events,
    aws_events_targets as targets,
    aws_dynamodb as dynamodb,
)
from constructs import Construct
from pathlib import Path


class StreamingStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.traffic_weather_stream = kinesis.Stream(
            self,
            "TrafficWeatherStream",
            stream_name="nyc-collision-traffic-weather",
            shard_count=1,
            retention_period=Duration.hours(24),
            removal_policy=RemovalPolicy.DESTROY,
        )
        # Locate the streaming/ folder from this CDK file.
        STREAMING_DIR = (
            Path(__file__).resolve().parents[2] / "streaming"
        )

        # Deploy the existing producer code to AWS Lambda.
        self.producer_lambda = lambda_.Function(
            self,
            "TrafficWeatherProducer",

            runtime=lambda_.Runtime.PYTHON_3_12,

            handler="producer_lambda.lambda_handler",

            code=lambda_.Code.from_asset(
                str(STREAMING_DIR)
            ),

            timeout=Duration.seconds(90),

            memory_size=256,

            environment={
                "KINESIS_STREAM_NAME":
                    self.traffic_weather_stream.stream_name,
            },
        )

        # Allow the producer to publish records to Kinesis.
        self.traffic_weather_stream.grant_write(
            self.producer_lambda
        )

        # Schedule the Producer Lambda every 5 minutes.
        self.producer_schedule = events.Rule(
            self,
            "TrafficWeatherProducerSchedule",

            schedule=events.Schedule.rate(
                Duration.minutes(5)
            ),

            # Keep disabled until we verify production safeguards.
            enabled=False,

            description=(
                "Poll NYC traffic and weather APIs "
                "every 5 minutes"
            ),
        )

        # Set the Producer Lambda as the schedule target.
        self.producer_schedule.add_target(
            targets.LambdaFunction(self.producer_lambda)
        )


        # Store incremental polling progress for P5.
        self.watermark_table = dynamodb.Table(
            self,
            "TrafficWatermarkTable",

            partition_key=dynamodb.Attribute(
                name="source_id",
                type=dynamodb.AttributeType.STRING,
            ),

            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,

            # Preserve polling progress if the stack is deleted.
            removal_policy=RemovalPolicy.RETAIN,
        )

        # Permit the producer to read and update its watermark.
        self.watermark_table.grant_read_write_data(
            self.producer_lambda
        )

        # Pass the table name into the Lambda environment.
        self.producer_lambda.add_environment(
            "WATERMARK_TABLE",
            self.watermark_table.table_name,
        )



