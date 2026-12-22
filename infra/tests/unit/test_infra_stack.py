'''
Unit tests for the CDK InfraStack. They synthesize the stack into a
CloudFormation template and check it without deploying anything.

They cover the S3 data lake buckets (security, versioning, lifecycle),
the cost budget, the Step Functions pipeline (lock handling, Silver gate,
replay and backfill), CloudWatch alarms, the EventBridge schedule, and
the Redshift Serverless warehouse (network access and usage limits).
'''

import json

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from infra.infra_stack import InfraStack


TEST_DBT_CLIENT_CIDRS = ["203.0.113.10/32", "198.51.100.20/32"]
TEST_CONTEXT = {
    "budget_email": "test@example.com",
    "dbt_client_cidr": ", ".join(TEST_DBT_CLIENT_CIDRS),
}


@pytest.fixture(scope="module")
def template():
    """
    Synthesize the stack once and share the template 
    across all tests
    """
    app = cdk.App(context=TEST_CONTEXT)
    stack = InfraStack(app, "TestStack")
    return Template.from_stack(stack)

def test_creates_three_buckets(template):
    template.resource_count_is("AWS::S3::Bucket", 3)

def test_all_buckets_block_public_access(template):
    template.all_resources_properties("AWS::S3::Bucket", {
        "PublicAccessBlockConfiguration": {
            "BlockPublicAcls": True,
            "BlockPublicPolicy": True,
            "IgnorePublicAcls": True,
            "RestrictPublicBuckets": True
        }
    })

def test_all_buckets_have_encrypted_with_s3_managed_keys(template):
    template.all_resources_properties("AWS::S3::Bucket", {
        "BucketEncryption": {
            "ServerSideEncryptionConfiguration": Match.array_with([
                Match.object_like({
                    "ServerSideEncryptionByDefault": {
                        "SSEAlgorithm": "AES256"
                    }
                })
            ])
        }
    })


def test_all_buckets_versioned(template):
    template.all_resources_properties("AWS::S3::Bucket", {
        "VersioningConfiguration": {"Status": "Enabled"}
    })

def test_all_buckets_have_lifecycle_rules(template):
    template.all_resources_properties("AWS::S3::Bucket", {
        "LifecycleConfiguration": {
            "Rules": Match.array_with([
                Match.object_like({
                    "Status": "Enabled",
                    "NoncurrentVersionExpiration": {"NoncurrentDays": 30},
                    "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7},
                })
            ])
        }
    })

def test_all_buckets_retained_on_delete(template):
    template.all_resources("AWS::S3::Bucket", {
        "DeletionPolicy": "Retain",
        "UpdateReplacePolicy": "Retain",
    })

def test_all_buckets_deny_non_https(template):
    template.resource_count_is("AWS::S3::BucketPolicy", 3)
    template.all_resources_properties("AWS::S3::BucketPolicy", {
        "PolicyDocument": {
            "Statement": Match.array_with([
                Match.object_like({
                    "Effect": "Deny",
                    "Condition": {"Bool": {"aws:SecureTransport": "false"}
                    }
                })
            ])
        }
    })

@pytest.mark.parametrize("layer", ["bronze", "silver", "gold"])
def test_each_layer_bucket_is_tagged(template, layer):
    template.has_resource_properties("AWS::S3::Bucket", {
        "Tags": Match.array_with([
            {"Key": "layer", "Value": layer},
            {"Key":"project", "Value": "nyc-risk"}
        ])
    })

def test_monthly_budget_alerts_at_five_dollars(template):
    template.has_resource_properties("AWS::Budgets::Budget", {
        "Budget": {
            "BudgetType": "COST",
            "TimeUnit": "MONTHLY",
            "BudgetLimit": {"Amount": 5, "Unit": "USD"},
        },
        "NotificationsWithSubscribers": [{
            "Notification": {
                "NotificationType": "ACTUAL",
                "ComparisonOperator": "GREATER_THAN",
                "Threshold": 5,
                "ThresholdType": "ABSOLUTE_VALUE",
            },
            "Subscribers": [{"SubscriptionType": "EMAIL", "Address": "test@example.com"}],
        }],
    })


def test_lookback_incomplete_alarm_needs_three_days_in_a_row(template):
    # Must match the status text printed by ingestion/lookback_collisions.py.
    template.has_resource_properties("AWS::Logs::MetricFilter", {
        "FilterPattern": '"LOOKBACK_STATUS=incomplete"',
    })
    template.has_resource_properties("AWS::CloudWatch::Alarm", {
        "MetricName": "LookbackIncomplete",
        "Period": 86400,
        "EvaluationPeriods": 3,
        "Threshold": 1,
        "TreatMissingData": "notBreaching",
    })



def state_machine_definition(template):
    """Return the definition of the single state machine as a dict."""
    machines = template.find_resources("AWS::StepFunctions::StateMachine")
    assert len(machines) == 1

    definition = next(iter(machines.values()))["Properties"]["DefinitionString"]

    # ARNs and table names are CloudFormation references until deploy.
    text = "".join(
        part if isinstance(part, str) else "PLACEHOLDER"
        for part in definition["Fn::Join"][1]
    )
    return json.loads(text)


def state_machine_states(template):
    return state_machine_definition(template)["States"]


def test_pipeline_lock_can_be_recovered_after_expiry(template):
    acquire = state_machine_states(template)["AcquirePipelineLock"]
    arguments = acquire["Arguments"]

    assert acquire["QueryLanguage"] == "JSONata"
    assert arguments["ConditionExpression"] == (
        "attribute_not_exists(lock_id) OR expires_at < :now"
    )
    assert "$states.context.State.EnteredTime" in arguments["Item"]["expires_at"]["N"]
    assert "$states.context.State.EnteredTime" in (
        arguments["ExpressionAttributeValues"][":now"]["N"]
    )
    # A later state needs the input, and a JSONata task would replace it.
    assert acquire["Output"] == "{% $states.input %}"


def test_pipeline_lock_outlives_the_execution_timeout(template):
    definition = state_machine_definition(template)
    expires_at = definition["States"]["AcquirePipelineLock"]["Arguments"]["Item"]["expires_at"]["N"]

    assert definition["TimeoutSeconds"] == 45 * 60
    assert expires_at.endswith(" + 3000) %}")


def test_lambda_failure_releases_lock_then_fails(template):
    states = state_machine_states(template)

    assert states["InvokeCollisionIngestion"]["Catch"] == [{
        "ErrorEquals": ["States.ALL"],
        "ResultPath": "$.ingestion_error",
        "Next": "ReleasePipelineLockAfterFailure",
    }]

    release = states["ReleasePipelineLockAfterFailure"]
    assert release["Next"] == "PipelineFailed"
    assert release["Parameters"] == states["ReleasePipelineLock"]["Parameters"]

    assert states["PipelineFailed"] == {
        "Type": "Fail",
        "ErrorPath": "$.ingestion_error.Error",
        "CausePath": "$.ingestion_error.Cause",
    }


def test_failed_release_still_reports_the_lambda_error(template):
    release = state_machine_states(template)["ReleasePipelineLockAfterFailure"]

    assert release["Retry"][0]["MaxAttempts"] == 3
    assert release["Catch"] == [{
        "ErrorEquals": ["States.ALL"],
        "ResultPath": "$.release_error",
        "Next": "PipelineFailed",
    }]


def test_shared_release_separates_complete_from_incomplete(template):
    states = state_machine_states(template)

    assert states["IngestionComplete"]["Next"] == "CheckRunSilver"
    assert states["IngestionIncomplete"]["Next"] == "CheckRunSilver"
    assert states["CheckRunSilver"]["Default"] == "ReleasePipelineLock"
    assert states["RunSilverJob"]["Next"] == "ReleasePipelineLock"
    assert states["ReleasePipelineLock"]["Next"] == "CheckFinalOutcome"

    # The release must keep the input, or this check has nothing to read.
    assert states["ReleasePipelineLock"]["ResultPath"] is None

    outcome = states["CheckFinalOutcome"]
    assert outcome["Choices"] == [{
        "Variable": "$.ingestion_state.caught_up",
        "BooleanEquals": True,
        "Next": "PipelineSucceeded",
    }]
    assert outcome["Default"] == "IngestionNotCaughtUp"

    assert states["IngestionNotCaughtUp"] == {
        "Type": "Fail",
        "Error": "IngestionIncomplete",
        "Cause": "Ingestion did not catch up within five attempts.",
    }


def test_normal_release_retries_and_tolerates_a_missing_lock(template):
    release = state_machine_states(template)["ReleasePipelineLock"]

    assert release["Retry"][0]["ErrorEquals"] == ["States.ALL"]
    assert release["Retry"][0]["MaxAttempts"] == 3
    assert release["Catch"] == [{
        "ErrorEquals": ["DynamoDb.ConditionalCheckFailedException"],
        "ResultPath": "$.release_error",
        "Next": "CheckFinalOutcome",
    }]


def test_lock_conflict_keeps_input_and_checks_the_trigger(template):
    states = state_machine_states(template)

    assert states["AcquirePipelineLock"]["Catch"] == [{
        "ErrorEquals": ["DynamoDb.ConditionalCheckFailedException"],
        "Output": "{% $states.input %}",
        "Next": "CheckLockConflictTrigger",
    }]

    check = states["CheckLockConflictTrigger"]
    assert check["Choices"] == [{
        "And": [
            {"Variable": "$.trigger", "IsPresent": True},
            {"Variable": "$.trigger", "StringEquals": "scheduled"},
        ],
        "Next": "ScheduledRunSkipped",
    }]
    assert check["Default"] == "LockAlreadyHeld"

    assert states["ScheduledRunSkipped"]["Type"] == "Succeed"
    assert states["LockAlreadyHeld"]["Error"] == "PipelineLockUnavailable"


def run_workflow(template, lambda_outcomes, glue_outcome=None, execution_input=None):
    """
    Follow the generated transitions with fake Lambda and Glue outcomes.

    An outcome containing "Error" acts as a failed task. Retries aren't
    simulated. Returns the visited state names and the final data.
    """
    definition = state_machine_definition(template)
    states = definition["States"]
    outcomes = iter(lambda_outcomes)
    data = {"trigger": "manual", **(execution_input or {})}
    visited = []
    name = definition["StartAt"]

    def get(path):
        value = data
        for key in path[2:].split("."):
            value = value[key]
        return value

    def put(path, value):
        target = data
        keys = path[2:].split(".")
        for key in keys[:-1]:
            target = target.setdefault(key, {})
        target[keys[-1]] = value

    def rule_matches(rule):
        if "Not" in rule:
            return not rule_matches(rule["Not"])
        if "And" in rule:
            return all(rule_matches(part) for part in rule["And"])
        if "IsPresent" in rule:
            try:
                get(rule["Variable"])
                return rule["IsPresent"]
            except KeyError:
                return not rule["IsPresent"]

        value = get(rule["Variable"])
        if "StringEquals" in rule:
            return value == rule["StringEquals"]
        if "BooleanEquals" in rule:
            return value is rule["BooleanEquals"]
        return value >= rule["NumericGreaterThanEquals"]

    for _ in range(100):
        visited.append(name)
        state = states[name]
        kind = state["Type"]

        if kind in ("Succeed", "Fail"):
            return visited, data

        if kind == "Choice":
            name = next(
                (c["Next"] for c in state["Choices"] if rule_matches(c)),
                state["Default"],
            )
            continue

        if kind == "Pass":
            if "Parameters" in state:
                value = {}
                for key, item in state["Parameters"].items():
                    if not key.endswith(".$"):
                        value[key] = item
                    elif item.startswith("States.MathAdd"):
                        value[key[:-2]] = get(item.split("(")[1].split(",")[0]) + 1
                    else:
                        value[key[:-2]] = get(item)
            else:
                value = state["Result"]
            put(state["ResultPath"], value)
            name = state["Next"]
            continue

        # Task states.
        if name in ("InvokeCollisionIngestion", "InvokeBackfill"):
            outcome = next(outcomes)
        elif name == "RunSilverJob":
            outcome = glue_outcome or {"JobRunState": "SUCCEEDED"}
        else:
            outcome = {}

        if "Error" in outcome:
            catcher = next(
                c for c in state["Catch"]
                if "States.ALL" in c["ErrorEquals"]
                or outcome["Error"] in c["ErrorEquals"]
            )
            put(catcher["ResultPath"], outcome)
            name = catcher["Next"]
            continue

        if state.get("ResultPath"):
            put(state["ResultPath"], outcome)
        name = state["Next"]

    raise AssertionError(f"Workflow did not finish: {visited[-10:]}")


def ingestion(caught_up, bronze_changed):
    return {
        "statusCode": 200,
        "caught_up": caught_up,
        "bronze_changed": bronze_changed,
        "lookback_ran": caught_up,
        "lookback_complete": True if caught_up else None,
    }


def test_caught_up_with_bronze_changes_runs_silver(template):
    visited, data = run_workflow(template, [ingestion(True, True)])

    assert visited.index("RunSilverJob") < visited.index("ReleasePipelineLock")
    assert visited[-1] == "PipelineSucceeded"
    assert "ReleasePipelineLockAfterFailure" not in visited
    assert data["ingestion_state"]["bronze_changed_any"] is True


def test_caught_up_without_changes_skips_silver(template):
    visited, _ = run_workflow(template, [ingestion(True, False)])

    assert "RunSilverJob" not in visited
    assert "ReleasePipelineLock" in visited
    assert visited[-1] == "PipelineSucceeded"


def test_incomplete_with_changes_runs_silver_then_fails(template):
    # Only the first attempt wrote data, so the flag must carry forward.
    outcomes = [ingestion(False, True)] + [ingestion(False, False)] * 4

    visited, data = run_workflow(template, outcomes)

    assert visited.count("InvokeCollisionIngestion") == 5
    assert visited.index("RunSilverJob") < visited.index("ReleasePipelineLock")
    assert visited[-1] == "IngestionNotCaughtUp"
    assert data["ingestion_state"]["caught_up"] is False


@pytest.mark.parametrize(
    "error",
    ["Glue.ConcurrentRunsExceededException", "States.TaskFailed"],
)
def test_glue_failure_releases_lock_and_keeps_the_error(template, error):
    failure = {"Error": error, "Cause": "Glue cause"}

    visited, data = run_workflow(
        template,
        [ingestion(True, True)],
        glue_outcome=failure,
    )

    assert visited[-3:] == [
        "RunSilverJob",
        "ReleasePipelineLockAfterFailure",
        "PipelineFailed",
    ]
    assert "ReleasePipelineLock" not in visited
    assert data["ingestion_error"] == failure


def test_lambda_failure_never_reaches_silver(template):
    failure = {"Error": "IngestionLockHeld", "Cause": "Lambda cause"}

    visited, data = run_workflow(template, [failure])

    assert "RunSilverJob" not in visited
    assert visited[-2:] == ["ReleasePipelineLockAfterFailure", "PipelineFailed"]
    assert data["ingestion_error"] == failure


def test_silver_job_waits_and_retries_only_when_busy(template):
    job = state_machine_states(template)["RunSilverJob"]

    assert job["Resource"].endswith(":states:::glue:startJobRun.sync")
    assert [r["ErrorEquals"] for r in job["Retry"]] == [
        ["Glue.ConcurrentRunsExceededException"]
    ]


def test_worst_case_runtime_fits_the_execution_timeout(template):
    definition = state_machine_definition(template)

    functions = template.find_resources("AWS::Lambda::Function")
    lambda_seconds = next(
        f["Properties"]["Timeout"]
        for f in functions.values()
        if f["Properties"].get("Handler") == "ingestion.lambda_handler.lambda_handler"
    )
    jobs = template.find_resources("AWS::Glue::Job", {
        "Properties": {"Name": "nyc-collision-silver-etl"},
    })
    glue_seconds = next(iter(jobs.values()))["Properties"]["Timeout"] * 60

    retry = definition["States"]["RunSilverJob"]["Retry"][0]
    busy_wait_seconds = retry["IntervalSeconds"] * retry["MaxAttempts"]

    worst_case = 5 * lambda_seconds + busy_wait_seconds + glue_seconds

    assert worst_case <= definition["TimeoutSeconds"]


@pytest.mark.parametrize(
    "metric_name",
    ["ExecutionsFailed", "ExecutionsTimedOut"],
)
def test_pipeline_alarm_emails_the_alert_topic(template, metric_name):
    alarms = template.find_resources("AWS::CloudWatch::Alarm", {
        "Properties": {
            "MetricName": metric_name,
            "Namespace": "AWS/States",
        },
    })

    assert len(alarms) == 1
    properties = next(iter(alarms.values()))["Properties"]

    assert properties["Threshold"] == 1
    assert properties["EvaluationPeriods"] == 1
    assert properties["TreatMissingData"] == "notBreaching"
    assert properties["ComparisonOperator"] == "GreaterThanOrEqualToThreshold"
    assert len(properties["AlarmActions"]) == 1
    assert "IngestionAlertTopic" in properties["AlarmActions"][0]["Ref"]


def test_alert_topic_is_exported_for_the_streaming_stack(template):
    template.has_output("AlertTopicArn", {
        "Value": {"Ref": Match.string_like_regexp("IngestionAlertTopic")},
        "Export": {"Name": "NycCollisionAlertTopicArn"},
    })


BACKFILL_INPUT = {
    "mode": "backfill",
    "backfill_start": "2026-10-01",
    "backfill_end": "2026-10-15",
}


def test_replay_skips_ingestion_and_runs_silver(template):
    visited, _ = run_workflow(template, [], execution_input={"mode": "replay"})

    assert "InvokeCollisionIngestion" not in visited
    assert "InvokeBackfill" not in visited
    assert visited.index("AcquirePipelineLock") < visited.index("RunSilverJob")
    assert visited.index("RunSilverJob") < visited.index("ReleasePipelineLock")
    assert visited[-1] == "PipelineSucceeded"


def test_replay_failure_releases_lock_and_keeps_the_error(template):
    failure = {"Error": "States.TaskFailed", "Cause": "Glue cause"}

    visited, data = run_workflow(
        template,
        [],
        glue_outcome=failure,
        execution_input={"mode": "replay"},
    )

    assert visited[-2:] == ["ReleasePipelineLockAfterFailure", "PipelineFailed"]
    assert data["ingestion_error"] == failure


def test_backfill_with_changes_runs_silver_once(template):
    visited, _ = run_workflow(
        template,
        [ingestion(True, True)],
        execution_input=BACKFILL_INPUT,
    )

    assert visited.count("InvokeBackfill") == 1
    assert "InvokeCollisionIngestion" not in visited
    assert "RunSilverJob" in visited
    assert visited[-1] == "PipelineSucceeded"


def test_backfill_without_changes_skips_silver(template):
    visited, _ = run_workflow(
        template,
        [ingestion(True, False)],
        execution_input=BACKFILL_INPUT,
    )

    assert "RunSilverJob" not in visited
    assert visited[-1] == "PipelineSucceeded"


def test_backfill_failure_releases_the_lock(template):
    failure = {"Error": "BackfillIncomplete", "Cause": "Lambda cause"}

    visited, data = run_workflow(
        template,
        [failure],
        execution_input=BACKFILL_INPUT,
    )

    assert "RunSilverJob" not in visited
    assert visited[-2:] == ["ReleasePipelineLockAfterFailure", "PipelineFailed"]
    assert data["ingestion_error"] == failure


@pytest.mark.parametrize("missing", ["backfill_start", "backfill_end"])
def test_invalid_backfill_is_rejected_before_taking_the_lock(template, missing):
    execution_input = {k: v for k, v in BACKFILL_INPUT.items() if k != missing}

    visited, _ = run_workflow(template, [], execution_input=execution_input)

    assert visited == ["ValidateRunInput", "InvalidBackfillInput"]


def test_backfill_payload_reaches_the_lambda(template):
    backfill = state_machine_states(template)["InvokeBackfill"]

    assert backfill["Parameters"] == {
        "mode": "backfill",
        "backfill_start.$": "$.backfill_start",
        "backfill_end.$": "$.backfill_end",
    }


def test_state_machine_has_its_production_name(template):
    template.has_resource_properties("AWS::StepFunctions::StateMachine", {
        "StateMachineName": "nyc-collision-pipeline",
    })


def test_glue_job_allows_one_concurrent_run(template):
    template.has_resource_properties("AWS::Glue::Job", {
        "Name": "nyc-collision-silver-etl",
        "ExecutionProperty": {"MaxConcurrentRuns": 1},
    })


def test_schedule_starts_only_the_state_machine(template):
    rules = template.find_resources("AWS::Events::Rule", {
        "Properties": {"ScheduleExpression": "cron(0 0 * * ? *)"},
    })
    assert len(rules) == 1
    rule = next(iter(rules.values()))["Properties"]

    assert rule["ScheduleExpression"] == "cron(0 0 * * ? *)"
    assert len(rule["Targets"]) == 1

    target = rule["Targets"][0]
    assert "PipelineStateMachine" in target["Arn"]["Ref"]
    assert json.loads(target["Input"]) == {"trigger": "scheduled"}
    assert "DeadLetterConfig" in target
    assert target["RetryPolicy"]["MaximumRetryAttempts"] == 2


def test_eventbridge_can_no_longer_invoke_the_lambda(template):
    permissions = template.find_resources("AWS::Lambda::Permission", {
        "Properties": {"Principal": "events.amazonaws.com"},
    })

    # Only the weather Lambda is invoked by EventBridge.
    for permission in permissions.values():
        target = permission["Properties"]["FunctionName"]["Fn::GetAtt"][0]
        assert target.startswith("WeatherIngestionLambda")


def test_undelivered_schedule_events_raise_an_alarm(template):
    template.resource_count_is("AWS::SQS::Queue", 1)
    template.has_resource_properties("AWS::CloudWatch::Alarm", {
        "MetricName": "ApproximateNumberOfMessagesVisible",
        "Namespace": "AWS/SQS",
        "Threshold": 1,
    })


def test_redshift_port_is_open_only_to_the_dbt_client(template):
    groups = template.find_resources("AWS::EC2::SecurityGroup")
    rules = [
        rule
        for group in groups.values()
        for rule in group["Properties"].get("SecurityGroupIngress", [])
    ]
    rules += [
        resource["Properties"]
        for resource in template.find_resources("AWS::EC2::SecurityGroupIngress").values()
    ]

    assert rules
    for rule in rules:
        assert rule.get("CidrIp") not in ("0.0.0.0/0", None)
        assert rule.get("CidrIpv6") is None
    assert [(r["FromPort"], r["ToPort"], r["CidrIp"]) for r in rules] == [
        (5439, 5439, cidr) for cidr in TEST_DBT_CLIENT_CIDRS
    ]


def test_redshift_workgroup_runs_in_three_subnets(template):
    workgroups = template.find_resources("AWS::RedshiftServerless::Workgroup")
    assert len(workgroups) == 1
    properties = next(iter(workgroups.values()))["Properties"]

    assert len(properties["SubnetIds"]) == 3
    assert len(properties["SecurityGroupIds"]) == 1
    template.resource_count_is("AWS::EC2::Subnet", 3)
    template.resource_count_is("AWS::EC2::NatGateway", 0)


@pytest.mark.parametrize(
    "cidr",
    [
        None, "", "0.0.0.0/0", "10.0.0.0/8", "203.0.113.0/23", "::/0",
        "not-an-ip", "203.0.113.10/24",
        # One bad entry rejects the whole list.
        "203.0.113.10/32,0.0.0.0/0",
        "203.0.113.10/32,",
        ",".join(f"203.0.113.{n}/32" for n in range(6)),
    ],
)
def test_stack_refuses_a_missing_or_wide_dbt_client_cidr(cidr):
    context = {"budget_email": "test@example.com"}
    if cidr is not None:
        context["dbt_client_cidr"] = cidr
    app = cdk.App(context=context)

    with pytest.raises(ValueError, match="dbt_client_cidr"):
        InfraStack(app, "RejectedStack")


def test_redshift_namespace_manages_its_own_admin_password(template):
    namespace = next(iter(
        template.find_resources("AWS::RedshiftServerless::Namespace").values()
    ))["Properties"]

    assert namespace["ManageAdminPassword"] is True
    assert namespace["AdminUsername"]
    assert "AdminUserPassword" not in namespace
    # Spectrum can use IAM_ROLE default.
    assert namespace["DefaultIamRoleArn"] in namespace["IamRoles"]


def test_redshift_workgroup_cannot_scale_past_its_base_capacity(template):
    workgroup = next(iter(
        template.find_resources("AWS::RedshiftServerless::Workgroup").values()
    ))["Properties"]

    assert workgroup["BaseCapacity"] == 4
    assert workgroup["MaxCapacity"] == workgroup["BaseCapacity"]


def test_warehouse_vpc_has_no_unused_s3_endpoint(template):
    template.resource_count_is("AWS::EC2::VPCEndpoint", 0)


def _usage_limit_calls(template):
    resources = template.find_resources("Custom::AWS")
    limits = {
        logical_id: resource
        for logical_id, resource in resources.items()
        if "UsageLimit" in logical_id
    }
    assert len(limits) == 1
    resource = next(iter(limits.values()))

    def decode(payload):
        # Create embeds the workgroup ARN token, so it is an Fn::Join.
        if isinstance(payload, dict):
            payload = "".join(
                part if isinstance(part, str) else "WORKGROUP_ARN"
                for part in payload["Fn::Join"][1]
            )
        return json.loads(payload)

    properties = resource["Properties"]
    return resource, {
        event: decode(properties[event])
        for event in ("Create", "Update", "Delete")
    }


def test_usage_limit_deactivates_the_workgroup_after_ten_rpu_hours(template):
    _, calls = _usage_limit_calls(template)
    create = calls["Create"]

    assert create["service"] == "redshift-serverless"
    assert create["action"] == "createUsageLimit"
    assert create["parameters"] == {
        "resourceArn": "WORKGROUP_ARN",
        "usageType": "serverless-compute",
        "period": "monthly",
        "amount": 10,
        "breachAction": "deactivate",
    }
    assert create["physicalResourceId"] == {
        "responsePath": "usageLimit.usageLimitId"
    }


def test_usage_limit_lifecycle_updates_and_deletes_the_same_limit(template):
    resource, calls = _usage_limit_calls(template)
    update, delete = calls["Update"], calls["Delete"]

    # Update edits the created limit instead of creating a second one.
    assert update["action"] == "updateUsageLimit"
    assert update["parameters"]["usageLimitId"] == "PHYSICAL:RESOURCEID:"
    assert update["parameters"]["amount"] == 10
    assert update["parameters"]["breachAction"] == "deactivate"
    assert update["physicalResourceId"] == {
        "responsePath": "usageLimit.usageLimitId"
    }

    # Delete removes it, and tolerates it already being gone.
    assert delete["action"] == "deleteUsageLimit"
    assert delete["parameters"] == {"usageLimitId": "PHYSICAL:RESOURCEID:"}
    assert delete["ignoreErrorCodesMatching"] == "ResourceNotFoundException"

    # Created after the workgroup exists and deleted before it.
    assert "CollisionWarehouseWorkgroup" in resource["DependsOn"]
    assert resource["DeletionPolicy"] == "Delete"


def test_usage_limit_custom_resource_can_only_manage_usage_limits(template):
    policies = [
        policy["Properties"]["PolicyDocument"]["Statement"]
        for logical_id, policy in template.find_resources("AWS::IAM::Policy").items()
        if logical_id.startswith("WarehouseComputeUsageLimit")
    ]

    assert policies == [[{
        "Action": [
            "redshift-serverless:CreateUsageLimit",
            "redshift-serverless:UpdateUsageLimit",
            "redshift-serverless:DeleteUsageLimit",
        ],
        "Effect": "Allow",
        "Resource": "*",
    }]]


@pytest.mark.parametrize(
    "value, expected",
    [
        ("203.0.113.10/32", ["203.0.113.10/32"]),
        (
            "203.0.113.10/32, 198.51.100.20/32",
            ["203.0.113.10/32", "198.51.100.20/32"],
        ),
        # Duplicates collapse to one rule.
        ("203.0.113.10/32,203.0.113.10/32", ["203.0.113.10/32"]),
    ],
)
def test_dbt_client_cidrs_accepts_one_or_more_networks(value, expected):
    from infra.infra_stack import validate_dbt_client_cidrs

    assert validate_dbt_client_cidrs(value) == expected


def workgroup_public_flag(extra_context):
    app = cdk.App(context={**TEST_CONTEXT, **extra_context})
    template = Template.from_stack(InfraStack(app, "TestStack"))
    [workgroup] = template.find_resources(
        "AWS::RedshiftServerless::Workgroup"
    ).values()
    return workgroup["Properties"]["PubliclyAccessible"]


def test_redshift_is_private_by_default_to_avoid_the_public_ip_charge(template):
    template.has_resource_properties("AWS::RedshiftServerless::Workgroup", {
        "PubliclyAccessible": False,
    })


def test_redshift_public_flag_opens_the_endpoint_for_dbt():
    assert workgroup_public_flag({"redshift_public": "true"}) is True


def test_redshift_public_flag_rejects_unknown_values():
    with pytest.raises(ValueError, match="redshift_public"):
        workgroup_public_flag({"redshift_public": "maybe"})


# ---- P6.1 weather ingestion ---------------------------------------------

def weather_function(template):
    functions = template.find_resources("AWS::Lambda::Function", {
        "Properties": {
            "Handler": "ingestion.weather.weather_handler.lambda_handler",
        },
    })
    assert len(functions) == 1
    return next(iter(functions.items()))


def test_weather_lambda_writes_bronze_weather_only(template):
    logical_id, function = weather_function(template)
    role_id = function["Properties"]["Role"]["Fn::GetAtt"][0]

    policies = template.find_resources("AWS::IAM::Policy", {
        "Properties": {"Roles": [{"Ref": role_id}]},
    })
    statements = [
        s
        for p in policies.values()
        for s in p["Properties"]["PolicyDocument"]["Statement"]
    ]
    s3_statements = [
        s for s in statements
        if any(str(a).startswith("s3:") for a in
               (s["Action"] if isinstance(s["Action"], list) else [s["Action"]]))
    ]

    assert len(s3_statements) == 1
    actions = s3_statements[0]["Action"]
    actions = actions if isinstance(actions, list) else [actions]
    assert not any(a.startswith(("s3:Get", "s3:List", "s3:Delete")) for a in actions)
    resource = json.dumps(s3_statements[0]["Resource"])
    assert "/weather/*" in resource


def test_weather_runs_daily_at_one_utc(template):
    logical_id, _ = weather_function(template)
    rules = template.find_resources("AWS::Events::Rule", {
        "Properties": {"ScheduleExpression": "cron(0 1 * * ? *)"},
    })
    assert len(rules) == 1
    target = next(iter(rules.values()))["Properties"]["Targets"][0]

    assert target["Arn"]["Fn::GetAtt"][0] == logical_id
    assert json.loads(target["Input"]) == {"mode": "daily"}


def test_weather_errors_email_the_alert_topic(template):
    logical_id, _ = weather_function(template)
    alarms = template.find_resources("AWS::CloudWatch::Alarm", {
        "Properties": {
            "MetricName": "Errors",
            "Dimensions": [{"Name": "FunctionName", "Value": {"Ref": logical_id}}],
        },
    })
    assert len(alarms) == 1
    actions = json.dumps(next(iter(alarms.values()))["Properties"]["AlarmActions"])
    assert "IngestionAlertTopic" in actions


def test_weather_lambda_is_tagged_sp6(template):
    _, function = weather_function(template)

    assert {"Key": "sp", "Value": "SP6"} in function["Properties"]["Tags"]


def test_weather_silver_job_runs_the_weather_script_with_iceberg(template):
    jobs = template.find_resources("AWS::Glue::Job", {
        "Properties": {"Name": "nyc-weather-silver-etl"},
    })
    assert len(jobs) == 1
    job = next(iter(jobs.values()))["Properties"]

    assert json.dumps(job["Command"]["ScriptLocation"]).endswith('glue/scripts/silver_weather.py"]]}')
    assert job["DefaultArguments"]["--datalake-formats"] == "iceberg"
    assert "glue_catalog" in json.dumps(job["DefaultArguments"]["--conf"])
    assert job["ExecutionProperty"] == {"MaxConcurrentRuns": 1}
    assert job["Tags"]["sp"] == "SP6"
