'''
This is the CDK stack for the real-time streaming pipeline. It defines
the AWS resources that carry traffic and weather events.

1. Creates an AWS Kinesis Data Stream (nyc-collision-traffic-weather)
   with one provisioned shard. It keeps records for 24 hours so they can
   be replayed, and it's deleted when the stack is destroyed.
2. Deploys the producer Lambda from the streaming/ folder
   (producer_lambda.lambda_handler, Python 3.12, 90-second timeout,
   256 MB) and passes it the stream name.
3. Gives the producer Lambda permission to write records to the stream.
'''

from aws_cdk import (
    Stack,
    aws_kinesis as kinesis,
    Duration,
    RemovalPolicy,
    aws_lambda as lambda_,
    aws_logs as logs,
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

