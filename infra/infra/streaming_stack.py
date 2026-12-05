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
     cdk deploy StreamingStack -c streaming_enabled=true -c producer_schedule_enabled=true

Cost switch: the Kinesis shard costs ~$10.80/month even when idle, so
everything except the DynamoDB tables and the Glue table is built only with
  cdk deploy StreamingStack -c streaming_enabled=true
A plain `cdk deploy StreamingStack` removes the stream, Lambdas, Firehose
and alarms again. Table data and the S3 archive are kept.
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
    Fn,
    aws_s3 as s3,
    aws_kinesisfirehose as firehose,
    aws_iam as iam,
    aws_glue as glue,
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
    aws_sns as sns,
)
from constructs import Construct


# The streaming/ folder holds the producer code.
STREAMING_DIR = Path(__file__).resolve().parents[2] / "streaming"

# Third-party dependencies (h3) for the consumer, built by
# scripts/build_streaming_layer.sh before every synth, diff and deploy.
STREAMING_LAYER_DIR = Path(__file__).resolve().parents[2] / "streaming_layer"

PRODUCER_SCHEDULE_MINUTES = 5

FIREHOSE_STREAM_NAME = "nyc-collision-traffic-weather-archive"

# 5 minutes, in milliseconds (the unit of Lambda's IteratorAge metric).
CONSUMER_LAG_THRESHOLD_MS = 5 * 60 * 1000


def flag_from_context(name, value):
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

    raise ValueError(f"{name} must be true or false, got {value!r}")


def schedule_enabled_from_context(value):
    return flag_from_context("producer_schedule_enabled", value)


class StreamingStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Reference the existing Bronze bucket from InfraStack.
        bronze_bucket_name = Fn.import_value(
            "NycCollisionBronzeBucketName"
        )

        self.bronze_bucket = s3.Bucket.from_bucket_name(
            self,
            "ExistingBronzeBucket",
            bronze_bucket_name,
        )

        streaming_enabled = flag_from_context(
            "streaming_enabled",
            self.node.try_get_context("streaming_enabled"),
        )
        schedule_enabled = schedule_enabled_from_context(
            self.node.try_get_context("producer_schedule_enabled")
        )
        if schedule_enabled and not streaming_enabled:
            raise ValueError(
                "producer_schedule_enabled=true needs streaming_enabled=true"
            )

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

        # This defines the structure the firehose will use for JSON to Parquet conversion.
        # AWS requries Glue schema to maatch the JSON fields
        self.streaming_glue_table = glue.CfnTable(
            self,
            "StreamingTrafficWeatherTable",
            catalog_id=self.account,
            database_name="nyc_collision_lakehouse",

            table_input=glue.CfnTable.TableInputProperty(
                name="streaming_traffic_weather",
                table_type="EXTERNAL_TABLE",

                parameters={
                    "classification": "parquet",
                    "EXTERNAL": "TRUE",
                },

                storage_descriptor=glue.CfnTable.StorageDescriptorProperty(
                    location=(
                        f"s3://{self.bronze_bucket.bucket_name}/"
                        "streaming/parquet/traffic-weather/"
                    ),

                    columns=[
                        glue.CfnTable.ColumnProperty(
                            name="event_id", type="string"
                        ),
                        glue.CfnTable.ColumnProperty(
                            name="event_type", type="string"
                        ),
                        glue.CfnTable.ColumnProperty(
                            name="source", type="string"
                        ),
                        glue.CfnTable.ColumnProperty(
                            name="observed_at", type="string"
                        ),
                        glue.CfnTable.ColumnProperty(
                            name="ingested_at", type="string"
                        ),
                        glue.CfnTable.ColumnProperty(
                            name="location",
                            type=(
                                "struct<link_id:string,borough:string,"
                                "link_points:string,latitude:double,"
                                "longitude:double>"
                            ),
                        ),
                        glue.CfnTable.ColumnProperty(
                            name="measurements",
                            type=(
                                "struct<speed_mph:double,"
                                "travel_time_seconds:double,"
                                "temperature_c:double,"
                                "precipitation_mm:double,"
                                "rain_mm:double,"
                                "wind_speed_kmh:double,"
                                "weather_code:int>"
                            ),
                        ),
                    ],

                    input_format=(
                        "org.apache.hadoop.hive.ql.io.parquet."
                        "MapredParquetInputFormat"
                    ),
                    output_format=(
                        "org.apache.hadoop.hive.ql.io.parquet."
                        "MapredParquetOutputFormat"
                    ),
                    serde_info=glue.CfnTable.SerdeInfoProperty(
                        serialization_library=(
                            "org.apache.hadoop.hive.ql.io.parquet.serde."
                            "ParquetHiveSerDe"
                        )
                    ),
                ),
            ),
        )

        # The Kinesis shard is billed every hour (~$10.80/month) even when
        # nothing is sent, so the paid pieces are built only when
        # streaming_enabled=true. With it off, the stack keeps just the
        # DynamoDB tables and the Glue table, which cost nothing idle.
        if not streaming_enabled:
            return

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

        # Every alarm below treats missing data as OK: with the producer
        # schedule off, no data is the normal state, not a failure.
        self.consumer_error_alarm = cloudwatch.Alarm(
            self,
            "TrafficWeatherConsumerErrorAlarm",
            metric=self.consumer_lambda.metric_errors(
                period=Duration.minutes(5),
                statistic="Sum",
            ),

            threshold=1,
            evaluation_periods=1,
            comparison_operator=(
                cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD
            ),
            treat_missing_data=(
                cloudwatch.TreatMissingData.NOT_BREACHING
            ),
            alarm_description=(
                "Streaming consumer Lambda had an execution error"
            ),
        )

        # IteratorAge is how long a record waited in Kinesis before the
        # consumer got it. Above 5 minutes twice in a row, the consumer is
        # falling behind the stream (or stuck retrying a bad batch).
        self.consumer_lag_alarm = cloudwatch.Alarm(
            self,
            "TrafficWeatherConsumerLagAlarm",
            metric=self.consumer_lambda.metric(
                "IteratorAge",
                period=Duration.minutes(1),
                statistic="Maximum",
            ),
            threshold=CONSUMER_LAG_THRESHOLD_MS,
            evaluation_periods=2,
            datapoints_to_alarm=2,
            comparison_operator=(
                cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD
            ),
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
            alarm_description=(
                "Streaming consumer is more than 5 minutes behind the "
                "Kinesis stream"
            ),
        )

        # Firehose needs permission to read Kinesis and write to S3.
        self.firehose_role = iam.Role(
            self,
            "StreamingFirehoseRole",
            assumed_by=iam.ServicePrincipal("firehose.amazonaws.com"),
        )


        self.streaming_firehose = firehose.CfnDeliveryStream(
            self,
            "TrafficWeatherFirehose",
            delivery_stream_name=FIREHOSE_STREAM_NAME,
            delivery_stream_type="KinesisStreamAsSource",

            kinesis_stream_source_configuration=(
                firehose.CfnDeliveryStream.KinesisStreamSourceConfigurationProperty(
                    kinesis_stream_arn=self.traffic_weather_stream.stream_arn,
                    role_arn=self.firehose_role.role_arn,
                )
            ),

            extended_s3_destination_configuration=(
                firehose.CfnDeliveryStream.ExtendedS3DestinationConfigurationProperty(
                    bucket_arn=self.bronze_bucket.bucket_arn,
                    role_arn=self.firehose_role.role_arn,

                    # Keep Parquet files separate from previously archived raw JSON.
                    prefix="streaming/parquet/traffic-weather/",

                    # Failed conversions are stored separately for inspection.
                    error_output_prefix=(
                        "streaming/errors/"
                        "!{firehose:error-output-type}/"
                    ),

                    # Format conversion requires a minimum 64 MiB buffer.
                    buffering_hints=(
                        firehose.CfnDeliveryStream.BufferingHintsProperty(
                            interval_in_seconds=300,
                            size_in_m_bs=64,
                        )
                    ),

                    data_format_conversion_configuration=(
                        firehose.CfnDeliveryStream.DataFormatConversionConfigurationProperty(
                            enabled=True,

                            # Interpret incoming records as JSON.
                            input_format_configuration=(
                                firehose.CfnDeliveryStream.InputFormatConfigurationProperty(
                                    deserializer=(
                                        firehose.CfnDeliveryStream.DeserializerProperty(
                                            open_x_json_ser_de=(
                                                firehose.CfnDeliveryStream.OpenXJsonSerDeProperty()
                                            )
                                        )
                                    )
                                )
                            ),

                            # Convert JSON into compressed Parquet.
                            output_format_configuration=(
                                firehose.CfnDeliveryStream.OutputFormatConfigurationProperty(
                                    serializer=(
                                        firehose.CfnDeliveryStream.SerializerProperty(
                                            parquet_ser_de=(
                                                firehose.CfnDeliveryStream.ParquetSerDeProperty(
                                                    compression="SNAPPY"
                                                )
                                            )
                                        )
                                    )
                                )
                            ),

                            # Read the schema from our existing Glue table.
                            schema_configuration=(
                                firehose.CfnDeliveryStream.SchemaConfigurationProperty(
                                    catalog_id=self.account,
                                    database_name="nyc_collision_lakehouse",
                                    table_name="streaming_traffic_weather",
                                    region=self.region,
                                    role_arn=self.firehose_role.role_arn,
                                    version_id="LATEST",
                                )
                            ),
                        )
                    ),
                )
            ),
        )

        # Read incoming traffic/weather events from Kinesis.
        self.traffic_weather_stream.grant_read(self.firehose_role)

        # Write the archived events into the existing Bronze bucket.
        self.bronze_bucket.grant_read_write(self.firehose_role)

        # Permissions for Firehose's S3 multipart upload operations.
        self.firehose_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "s3:AbortMultipartUpload",
                    "s3:ListBucketMultipartUploads",
                ],
                resources=[self.bronze_bucket.bucket_arn],
            )
        )

        # Let Firehose read the Glue table schema.
        self.firehose_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "glue:GetTable",
                    "glue:GetTableVersion",
                    "glue:GetTableVersions",
                ],
                resources=[
                    f"arn:aws:glue:{self.region}:{self.account}:catalog",
                    f"arn:aws:glue:{self.region}:{self.account}:database/nyc_collision_lakehouse",
                    f"arn:aws:glue:{self.region}:{self.account}:table/nyc_collision_lakehouse/streaming_traffic_weather",
                ],
            )
        )

        # Firehose checks its role's permissions when it's created, and
        # CfnDeliveryStream (L1) doesn't wait for the role's policy on its
        # own. Depending on the role includes its DefaultPolicy.
        self.streaming_firehose.node.add_dependency(self.firehose_role)

        # Parquet conversion reads its schema from this table.
        self.streaming_firehose.add_dependency(self.streaming_glue_table)

        def firehose_metric(name, statistic, minutes):
            return cloudwatch.Metric(
                namespace="AWS/Firehose",
                metric_name=name,
                dimensions_map={"DeliveryStreamName": FIREHOSE_STREAM_NAME},
                period=Duration.minutes(minutes),
                statistic=statistic,
            )

        # DeliveryToS3.Success is 1 for each S3 write that worked and 0 for
        # each that failed. Firehose keeps retrying a failed write, so a
        # 15-minute window whose best value is still 0 means writes were
        # attempted and none succeeded. Buffering alone never makes it 0.
        self.firehose_delivery_alarm = cloudwatch.Alarm(
            self,
            "FirehoseS3DeliveryFailureAlarm",
            metric=firehose_metric("DeliveryToS3.Success", "Maximum", 15),
            threshold=1,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.LESS_THAN_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
            alarm_description=(
                "Firehose could not write to the Bronze bucket for 15 minutes"
            ),
        )

        # Records that fail JSON-to-Parquet conversion are still written to
        # S3 (under streaming/errors/), so DeliveryToS3.Success stays 1.
        # This alarm catches that case, e.g. a schema change in the events.
        self.firehose_conversion_alarm = cloudwatch.Alarm(
            self,
            "FirehoseParquetConversionFailureAlarm",
            metric=firehose_metric("FailedConversion.Records", "Sum", 5),
            threshold=1,
            evaluation_periods=1,
            comparison_operator=(
                cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD
            ),
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
            alarm_description=(
                "Firehose failed to convert records to Parquet; they were "
                "written to streaming/errors/ instead"
            ),
        )

        # Email the alarms through InfraStack's existing SNS topic.
        alert_topic = sns.Topic.from_topic_arn(
            self,
            "ExistingAlertTopic",
            Fn.import_value("NycCollisionAlertTopicArn"),
        )

        for alarm in (
            self.consumer_error_alarm,
            self.consumer_lag_alarm,
            self.firehose_delivery_alarm,
            self.firehose_conversion_alarm,
        ):
            alarm.add_alarm_action(cw_actions.SnsAction(alert_topic))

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
