'''
1. Creates an AWS Kinesis Data Stream
2. Starts with one provisioned shard
3. Keeps records available for replay for 24 hours
4. Allows the stream to be deleted when stack is destroyed.

'''

from aws_cdk import (
    Stack,
    aws_kinesis as kinesis,
    Duration,
    RemovalPolicy,
)
from constructs import Construct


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
