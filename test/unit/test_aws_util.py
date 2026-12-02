import json
import types

import pytest
from botocore.exceptions import ClientError, UnknownServiceError

from metaflow.exception import MetaflowException
from metaflow.plugins.aws.aws_utils import validate_aws_tag
from metaflow.plugins.aws.step_functions.event_bridge_client import EventBridgeClient
from metaflow.plugins.aws.step_functions.step_functions import (
    StepFunctions,
    StepFunctionsException,
    StepFunctionsSchedulingException,
    _get_schedule_timezone_marker,
    _uses_scheduler_in_deployment,
    _with_schedule_timezone_marker,
)


class _ResourceNotFound(ClientError):
    def __init__(self):
        super().__init__(
            {"Error": {"Code": "ResourceNotFoundException", "Message": "missing"}},
            "op",
        )


class _Conflict(ClientError):
    def __init__(self):
        super().__init__(
            {"Error": {"Code": "ConflictException", "Message": "exists"}},
            "CreateSchedule",
        )


def _access_denied(op="op"):
    return ClientError(
        {"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
        op,
    )


def _validation_error(op="op"):
    return ClientError(
        {"Error": {"Code": "ValidationException", "Message": "invalid timezone"}},
        op,
    )


@pytest.fixture
def make_sfn_with_schedule():
    """Minimal StepFunctions stand-in exposing _cron, _timezone, and trigger_explanation."""

    def _make(schedule_value=None, timezone_value=None, has_decorator=True):
        decos = (
            {
                "schedule": [
                    types.SimpleNamespace(
                        schedule=schedule_value, timezone=timezone_value
                    )
                ]
            }
            if has_decorator
            else {}
        )
        instance = object.__new__(StepFunctions)
        instance.flow = types.SimpleNamespace(_flow_decorators=decos)
        instance.name = "MyFlow"
        instance.event_bridge_rule = "MyFlow"
        return instance

    return _make


@pytest.fixture
def eb_clients(mocker):
    """Patch get_aws_client with isolated mock events and scheduler clients."""
    events = mocker.MagicMock()
    events.exceptions = types.SimpleNamespace(
        ResourceNotFoundException=_ResourceNotFound
    )
    events.remove_targets.return_value = {"FailedEntryCount": 0}
    events.delete_rule.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

    scheduler = mocker.MagicMock()
    scheduler.exceptions = types.SimpleNamespace(
        ResourceNotFoundException=_ResourceNotFound,
        ConflictException=_Conflict,
    )
    scheduler.delete_schedule.return_value = {
        "ResponseMetadata": {"HTTPStatusCode": 200}
    }

    def _get_client(service, **kwargs):
        return {"events": events, "scheduler": scheduler}[service]

    mocker.patch(
        "metaflow.plugins.aws.aws_client.get_aws_client", side_effect=_get_client
    )
    return events, scheduler


@pytest.mark.parametrize(
    "has_decorator, schedule_value, timezone_value, expected",
    [
        (False, None, None, (None, None)),
        (True, "0 0 * * ? *", None, ("0 0 * * ? *", None)),
        (True, "0 0 * * ? *", "America/New_York", ("0 0 * * ? *", "America/New_York")),
        (True, "0 0 * * ? *", "  Europe/London  ", ("0 0 * * ? *", "Europe/London")),
        (True, None, "America/New_York", (None, None)),
    ],
    ids=[
        "no_decorator",
        "utc_default",
        "with_timezone",
        "trimmed_timezone",
        "inactive_schedule_ignores_timezone",
    ],
)
def test_sfn_cron_and_timezone_resolution(
    make_sfn_with_schedule, has_decorator, schedule_value, timezone_value, expected
):
    sfn = make_sfn_with_schedule(
        schedule_value=schedule_value,
        timezone_value=timezone_value,
        has_decorator=has_decorator,
    )
    assert (sfn._cron(), sfn._timezone()) == expected


@pytest.mark.parametrize("bad_tz", ["", "   ", 123], ids=["empty", "spaces", "non_str"])
def test_sfn_invalid_timezone_raises(make_sfn_with_schedule, bad_tz):
    sfn = make_sfn_with_schedule(schedule_value="0 0 * * ? *", timezone_value=bad_tz)
    with pytest.raises(StepFunctionsException, match="Invalid timezone"):
        sfn._timezone()


@pytest.mark.parametrize(
    "cron, timezone, expected_substrs",
    [
        (None, None, ["No triggers defined."]),
        ("0 0 * * ? *", None, ["AWS EventBridge.", "*MyFlow*"]),
        (
            "0 0 * * ? *",
            "America/New_York",
            ["AWS EventBridge Scheduler", "America/New_York", "*MyFlow*"],
        ),
    ],
    ids=["no_cron", "utc_rule", "scheduler_with_timezone"],
)
def test_sfn_trigger_explanation(
    make_sfn_with_schedule, cron, timezone, expected_substrs
):
    sfn = make_sfn_with_schedule(schedule_value=cron, timezone_value=timezone)
    sfn._cron = cron
    sfn._timezone = timezone
    explanation = sfn.trigger_explanation()
    for substr in expected_substrs:
        assert substr in explanation


def test_sfn_schedule_passes_timezone_to_event_bridge_client(
    make_sfn_with_schedule, mocker, monkeypatch
):
    import metaflow.plugins.aws.step_functions.step_functions as sfn_mod

    monkeypatch.setattr(sfn_mod, "EVENTS_SFN_ACCESS_IAM_ROLE", "arn:aws:iam::1:role/eb")
    mock_eb = mocker.MagicMock()
    for method in (
        "cron",
        "timezone",
        "require_scheduler_cleanup",
        "role_arn",
        "state_machine_arn",
    ):
        getattr(mock_eb, method).return_value = mock_eb
    mock_eb.schedule.return_value = "MyFlow"
    mocker.patch.object(sfn_mod, "EventBridgeClient", return_value=mock_eb)

    sfn = make_sfn_with_schedule(
        schedule_value="0 0 * * ? *", timezone_value="America/New_York"
    )
    sfn._cron = "0 0 * * ? *"
    sfn._timezone = "America/New_York"
    sfn._had_scheduler = False
    sfn._state_machine_arn = "arn:aws:states:us-east-1:1:stateMachine:MyFlow"

    sfn.schedule()

    mock_eb.cron.assert_called_once_with("0 0 * * ? *")
    mock_eb.timezone.assert_called_once_with("America/New_York")
    mock_eb.require_scheduler_cleanup.assert_called_once_with(False)
    mock_eb.schedule.assert_called_once_with()
    assert sfn.event_bridge_rule == "MyFlow"


def test_sfn_schedule_wraps_client_errors(
    make_sfn_with_schedule, eb_clients, monkeypatch
):
    import metaflow.plugins.aws.step_functions.step_functions as sfn_mod

    _, scheduler = eb_clients
    scheduler.create_schedule.side_effect = _validation_error("CreateSchedule")
    monkeypatch.setattr(sfn_mod, "EVENTS_SFN_ACCESS_IAM_ROLE", "arn:aws:iam::1:role/eb")

    sfn = make_sfn_with_schedule(
        schedule_value="0 0 * * ? *", timezone_value="Bad/Zone"
    )
    sfn._cron = "0 0 * * ? *"
    sfn._timezone = "Bad/Zone"
    sfn._state_machine_arn = "arn:aws:states:us-east-1:1:stateMachine:MyFlow"

    with pytest.raises(StepFunctionsSchedulingException, match="ValidationException"):
        sfn.schedule()


def test_event_bridge_utc_schedule_uses_rules_and_cleans_scheduler(eb_clients):
    events, scheduler = eb_clients
    scheduler.delete_schedule.side_effect = _ResourceNotFound()

    name = (
        EventBridgeClient("MyFlow")
        .cron("0 0 * * ? *")
        .timezone(None)
        .role_arn("arn:aws:iam::1:role/eb")
        .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
        .schedule()
    )

    assert name == "MyFlow"
    events.put_rule.assert_called_once()
    assert events.put_rule.call_args[1]["ScheduleExpression"] == "cron(0 0 * * ? *)"
    events.put_targets.assert_called_once()
    scheduler.create_schedule.assert_not_called()
    scheduler.delete_schedule.assert_called_once_with(Name="MyFlow")


def test_event_bridge_timezone_schedule_creates_scheduler_and_cleans_rule(eb_clients):
    events, scheduler = eb_clients
    events.remove_targets.side_effect = _ResourceNotFound()

    name = (
        EventBridgeClient("MyFlow")
        .cron("0 0 * * ? *")
        .timezone("America/New_York")
        .role_arn("arn:aws:iam::1:role/eb")
        .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
        .schedule()
    )

    assert name == "MyFlow"
    scheduler.create_schedule.assert_called_once_with(
        Name="MyFlow",
        ScheduleExpression="cron(0 0 * * ? *)",
        ScheduleExpressionTimezone="America/New_York",
        FlexibleTimeWindow={"Mode": "OFF"},
        Description="Metaflow generated schedule for MyFlow",
        State="ENABLED",
        Target={
            "Arn": "arn:aws:states:us-east-1:1:stateMachine:MyFlow",
            "Input": json.dumps({"Parameters": json.dumps({})}),
            "RoleArn": "arn:aws:iam::1:role/eb",
        },
    )
    scheduler.update_schedule.assert_not_called()
    events.put_rule.assert_not_called()
    events.remove_targets.assert_called_once_with(Rule="MyFlow", Ids=["MyFlow"])


def test_event_bridge_timezone_schedule_updates_on_conflict(eb_clients):
    _, scheduler = eb_clients
    scheduler.create_schedule.side_effect = _Conflict()

    (
        EventBridgeClient("MyFlow")
        .cron("0 6 * * ? *")
        .timezone("Asia/Kolkata")
        .role_arn("arn:aws:iam::1:role/eb")
        .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
        .schedule()
    )

    scheduler.create_schedule.assert_called_once()
    scheduler.update_schedule.assert_called_once()
    update_kwargs = scheduler.update_schedule.call_args[1]
    assert update_kwargs["ScheduleExpressionTimezone"] == "Asia/Kolkata"
    assert update_kwargs["ScheduleExpression"] == "cron(0 6 * * ? *)"


def test_event_bridge_disable_clears_both_backends(eb_clients):
    events, scheduler = eb_clients

    EventBridgeClient("MyFlow").cron(None).timezone("America/New_York").schedule()

    events.disable_rule.assert_called_once_with(Name="MyFlow")
    scheduler.delete_schedule.assert_called_once_with(Name="MyFlow")


def test_event_bridge_delete_handles_both_backends_and_legacy_iam(eb_clients):
    events, scheduler = eb_clients
    ok = {"ResponseMetadata": {"HTTPStatusCode": 200}}

    # Only scheduler exists (rule raises ResourceNotFoundException)
    events.remove_targets.side_effect = _ResourceNotFound()
    assert EventBridgeClient("MyFlow").delete() == ok
    scheduler.delete_schedule.assert_called_once_with(Name="MyFlow")

    # Neither exists
    scheduler.delete_schedule.side_effect = _ResourceNotFound()
    assert EventBridgeClient("MyFlow").delete() is None

    # DeleteSchedule denied, but get_schedule confirms absent -> tolerated
    events.remove_targets.side_effect = None
    events.remove_targets.return_value = {"FailedEntryCount": 0}
    scheduler.delete_schedule.side_effect = _access_denied("DeleteSchedule")
    scheduler.get_schedule.side_effect = _ResourceNotFound()
    assert EventBridgeClient("MyFlow").delete() == ok

    # Active schedule exists when DeleteSchedule is denied -> must raise
    scheduler.get_schedule.side_effect = None
    scheduler.get_schedule.return_value = {"Name": "MyFlow", "State": "ENABLED"}
    with pytest.raises(ClientError, match="AccessDeniedException"):
        EventBridgeClient("MyFlow").delete()

    # Events-only IAM (both DeleteSchedule & GetSchedule denied):
    # - Legacy UTC flow (require_scheduler_cleanup=False) succeeds
    # - Flow that previously used Scheduler (require_scheduler_cleanup=True) raises
    scheduler.get_schedule.side_effect = _access_denied("GetSchedule")
    assert EventBridgeClient("MyFlow").delete() == ok
    with pytest.raises(ClientError, match="AccessDeniedException"):
        EventBridgeClient("MyFlow").require_scheduler_cleanup(True).delete()

    # Non-missing/non-access-denied errors must propagate
    events.remove_targets.side_effect = _validation_error("RemoveTargets")
    with pytest.raises(ClientError, match="ValidationException"):
        EventBridgeClient("MyFlow").delete()


def test_event_bridge_legacy_events_only_iam_utc_flows_succeed(eb_clients):
    _, scheduler = eb_clients
    scheduler.delete_schedule.side_effect = _access_denied("DeleteSchedule")
    scheduler.get_schedule.side_effect = _access_denied("GetSchedule")

    # Legacy UTC deploy and schedule reset succeed without scheduler:* permissions
    assert (
        EventBridgeClient("MyFlow")
        .cron("0 0 * * ? *")
        .timezone(None)
        .role_arn("arn:aws:iam::1:role/eb")
        .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
        .schedule()
    ) == "MyFlow"
    EventBridgeClient("MyFlow").cron(None).schedule()

    # But if this flow previously used Scheduler, unconfirmed cleanup must fail loudly
    with pytest.raises(ClientError, match="AccessDeniedException"):
        (
            EventBridgeClient("MyFlow")
            .cron("0 0 * * ? *")
            .timezone(None)
            .require_scheduler_cleanup(True)
            .role_arn("arn:aws:iam::1:role/eb")
            .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
            .schedule()
        )
    with pytest.raises(ClientError, match="AccessDeniedException"):
        (
            EventBridgeClient("MyFlow")
            .cron(None)
            .require_scheduler_cleanup(True)
            .schedule()
        )


def _sfn_definition(tz=None):
    params = {"metaflow.production_token": "tok"}
    if tz:
        params["metaflow.schedule_timezone"] = tz
    return json.dumps(
        {
            "StartAt": "start",
            "States": {"start": {"Parameters": {"Parameters": params}}},
        },
        indent=4,
    )


def test_sfn_deployment_tracks_scheduler_usage_for_cleanup(mocker, monkeypatch):
    import metaflow.plugins.aws.step_functions.step_functions as sfn_mod

    with_tz = {"definition": _sfn_definition("America/New_York")}
    without_tz = {"definition": _sfn_definition(None)}

    assert _get_schedule_timezone_marker(with_tz) == "America/New_York"
    assert _get_schedule_timezone_marker(without_tz) is None
    assert _uses_scheduler_in_deployment(with_tz) is True
    assert _uses_scheduler_in_deployment(without_tz) is False
    assert _uses_scheduler_in_deployment(None) is False
    preserved = _with_schedule_timezone_marker(
        _sfn_definition(None), "America/New_York"
    )
    assert _uses_scheduler_in_deployment({"definition": preserved}) is True

    monkeypatch.setattr(sfn_mod, "SFN_IAM_ROLE", "arn:aws:iam::1:role/sfn")
    sfn_client = mocker.MagicMock()
    sfn_client.get.return_value = with_tz
    sfn_client.push.return_value = "arn:aws:states:us-east-1:1:stateMachine:MyFlow"
    mocker.patch.object(sfn_mod, "StepFunctionsClient", return_value=sfn_client)

    eb_mock = mocker.MagicMock()
    eb_mock.require_scheduler_cleanup.return_value = eb_mock
    eb_mock.delete.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    mocker.patch.object(sfn_mod, "EventBridgeClient", return_value=eb_mock)

    # Deploy switching back to UTC preserves prior Scheduler marker until cleanup
    sfn = object.__new__(StepFunctions)
    sfn.name = "MyFlow"
    sfn._client = sfn_client
    sfn._cron = "0 0 * * ? *"
    sfn._timezone = None
    sfn._had_scheduler = False
    sfn._preserved_schedule_timezone = None
    sfn._log_execution_history = False
    sfn._workflow = types.SimpleNamespace(
        to_json=lambda pretty=False: _sfn_definition(None)
    )
    sfn.deploy(log_execution_history=False)
    assert sfn._had_scheduler is True
    pushed_def = sfn_client.push.call_args[1]["definition"]
    assert _get_schedule_timezone_marker({"definition": pushed_def}) == (
        "America/New_York"
    )

    # Delete also forwards had_scheduler=True from existing state machine definition
    StepFunctions.delete("MyFlow")
    eb_mock.require_scheduler_cleanup.assert_called_with(True)


def test_sfn_retry_preserves_scheduler_marker_until_cleanup_succeeds(
    mocker, monkeypatch, eb_clients
):
    import metaflow.plugins.aws.step_functions.step_functions as sfn_mod

    events, scheduler = eb_clients
    events.remove_targets.side_effect = _ResourceNotFound()
    monkeypatch.setattr(sfn_mod, "SFN_IAM_ROLE", "arn:aws:iam::1:role/sfn")
    monkeypatch.setattr(
        sfn_mod,
        "SFN_EXECUTION_LOG_GROUP_ARN",
        "arn:aws:logs:us-east-1:1:log-group:test",
    )
    monkeypatch.setattr(
        sfn_mod, "EVENTS_SFN_ACCESS_IAM_ROLE", "arn:aws:iam::1:role/eb"
    )

    stored = {
        "stateMachineArn": "arn:aws:states:us-east-1:1:stateMachine:MyFlow",
        "definition": _sfn_definition("America/New_York"),
    }
    sfn_client = mocker.MagicMock()
    sfn_client.get.side_effect = lambda name: dict(stored) if stored else None

    def _push(name, definition, role_arn, log_execution_history=False):
        stored["definition"] = definition
        return stored["stateMachineArn"]

    sfn_client.push.side_effect = _push
    sfn_client.delete.side_effect = lambda name: stored.clear() or True
    mocker.patch.object(sfn_mod, "StepFunctionsClient", return_value=sfn_client)

    def _make_sfn(cron, tz=None):
        sfn = object.__new__(StepFunctions)
        sfn.name = "MyFlow"
        sfn._client = sfn_client
        sfn._cron = cron
        sfn._timezone = tz
        sfn._had_scheduler = False
        sfn._preserved_schedule_timezone = None
        sfn._log_execution_history = False
        sfn._state_machine_arn = None
        sfn._workflow = types.SimpleNamespace(
            to_json=lambda pretty=False: _sfn_definition(tz if cron else None)
        )
        return sfn

    # 1. Both DeleteSchedule and GetSchedule denied while switching Scheduler -> UTC
    scheduler.delete_schedule.side_effect = _access_denied("DeleteSchedule")
    scheduler.get_schedule.side_effect = _access_denied("GetSchedule")

    for _ in range(2):
        sfn = _make_sfn("0 0 * * ? *", None)
        sfn.deploy(log_execution_history=False)
        assert sfn._had_scheduler is True
        with pytest.raises(
            StepFunctionsSchedulingException, match="AccessDeniedException"
        ):
            sfn.schedule()
        # Marker remains stored for retries and no competing UTC rule was created
        assert _get_schedule_timezone_marker(stored) == "America/New_York"
        events.put_rule.assert_not_called()

    # 2. Removing @schedule entirely also keeps marker across failed retries
    sfn_reset = _make_sfn(None, None)
    sfn_reset.deploy(log_execution_history=False)
    with pytest.raises(
        StepFunctionsSchedulingException, match="AccessDeniedException"
    ):
        sfn_reset.schedule()
    assert _get_schedule_timezone_marker(stored) == "America/New_York"

    # 3. Once Scheduler cleanup succeeds, UTC rule is created and marker is cleared
    scheduler.delete_schedule.side_effect = None
    scheduler.delete_schedule.return_value = {}
    sfn_ok = _make_sfn("0 0 * * ? *", None)
    sfn_ok.deploy(log_execution_history=True)
    sfn_ok.schedule()
    events.put_rule.assert_called_once()
    assert sfn_client.push.call_args[1]["log_execution_history"] is True
    assert _get_schedule_timezone_marker(stored) is None
    assert sfn_ok._had_scheduler is False

    # 4. Subsequent events-only UTC deploy succeeds without Scheduler permissions
    scheduler.delete_schedule.side_effect = _access_denied("DeleteSchedule")
    sfn_legacy = _make_sfn("0 0 * * ? *", None)
    sfn_legacy.deploy(log_execution_history=False)
    assert sfn_legacy._had_scheduler is False
    sfn_legacy.schedule()

    # 5. Delete also preserves state machine marker until Scheduler cleanup succeeds
    stored["definition"] = _sfn_definition("Asia/Kolkata")
    with pytest.raises(ClientError, match="AccessDeniedException"):
        StepFunctions.delete("MyFlow")
    sfn_client.delete.assert_not_called()
    assert _get_schedule_timezone_marker(stored) == "Asia/Kolkata"

    scheduler.delete_schedule.side_effect = None
    assert StepFunctions.delete("MyFlow") == ({}, True)
    sfn_client.delete.assert_called_once_with("MyFlow")


def test_event_bridge_switch_raises_if_cleanup_unconfirmed(eb_clients):
    events, scheduler = eb_clients

    # Switching back to UTC fails before creating a competing rule if scheduler delete fails
    scheduler.delete_schedule.side_effect = _access_denied("DeleteSchedule")
    scheduler.get_schedule.return_value = {"Name": "MyFlow", "State": "ENABLED"}
    with pytest.raises(ClientError, match="AccessDeniedException"):
        (
            EventBridgeClient("MyFlow")
            .cron("0 0 * * ? *")
            .timezone(None)
            .role_arn("arn:aws:iam::1:role/eb")
            .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
            .schedule()
        )
    events.put_rule.assert_not_called()

    # Disabling (@schedule removed) fails if active scheduler cannot be deleted
    with pytest.raises(ClientError, match="AccessDeniedException"):
        EventBridgeClient("MyFlow").cron(None).schedule()

    # Reverse switch (Rule -> Scheduler) fails if old rule exists on denied delete
    events.remove_targets.side_effect = _access_denied("RemoveTargets")
    events.describe_rule.return_value = {"Name": "MyFlow", "State": "ENABLED"}
    with pytest.raises(ClientError, match="AccessDeniedException"):
        (
            EventBridgeClient("MyFlow")
            .cron("0 0 * * ? *")
            .timezone("America/New_York")
            .role_arn("arn:aws:iam::1:role/eb")
            .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
            .schedule()
        )

    # Reverse switch succeeds if describe_rule confirms no old rule exists
    events.describe_rule.side_effect = _ResourceNotFound()
    assert (
        EventBridgeClient("MyFlow")
        .cron("0 0 * * ? *")
        .timezone("America/New_York")
        .role_arn("arn:aws:iam::1:role/eb")
        .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
        .schedule()
    ) == "MyFlow"


def test_event_bridge_older_boto3_without_scheduler_service(mocker):
    events = mocker.MagicMock()
    events.exceptions = types.SimpleNamespace(
        ResourceNotFoundException=_ResourceNotFound
    )
    events.remove_targets.return_value = {"FailedEntryCount": 0}
    events.delete_rule.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def _get_client(service, **kwargs):
        if service == "events":
            return events
        raise UnknownServiceError(
            service_name=service, known_service_names=["events", "stepfunctions"]
        )

    mocker.patch(
        "metaflow.plugins.aws.aws_client.get_aws_client", side_effect=_get_client
    )

    # Legacy UTC schedule, disable, and delete work without Scheduler support
    assert (
        EventBridgeClient("MyFlow")
        .cron("0 0 * * ? *")
        .timezone(None)
        .role_arn("arn:aws:iam::1:role/eb")
        .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
        .schedule()
    ) == "MyFlow"
    EventBridgeClient("MyFlow").cron(None).schedule()
    assert EventBridgeClient("MyFlow").delete() == {
        "ResponseMetadata": {"HTTPStatusCode": 200}
    }

    # Explicit timezone scheduling or required cleanup fails clearly on older boto3
    with pytest.raises(RuntimeError, match="Upgrade boto3"):
        (
            EventBridgeClient("MyFlow")
            .cron("0 0 * * ? *")
            .timezone("America/New_York")
            .role_arn("arn:aws:iam::1:role/eb")
            .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:MyFlow")
            .schedule()
        )
    with pytest.raises(RuntimeError, match="Upgrade boto3"):
        EventBridgeClient("MyFlow").require_scheduler_cleanup(True).delete()


def test_event_bridge_long_name_respects_64_char_limit(eb_clients):
    _, scheduler = eb_clients
    long_name = "a" * 80

    formatted_name = (
        EventBridgeClient(long_name)
        .cron("0 0 * * ? *")
        .timezone("America/New_York")
        .role_arn("arn:aws:iam::1:role/eb")
        .state_machine_arn("arn:aws:states:us-east-1:1:stateMachine:" + long_name)
        .schedule()
    )

    assert len(formatted_name) == 64
    assert scheduler.create_schedule.call_args[1]["Name"] == formatted_name


@pytest.mark.parametrize(
    "key, value, should_raise",
    [
        ("test", "value", False),
        ("test-with@chars+ - = ._/", "value@with.chars-+ - = ._/", False),
        (
            "a" * 128,
            "ok",
            False,
        ),  # <=128 char key should work.
        ("a" * 129, "ok", True),  # >128 char key should fail.
        (
            "ok",
            "a" * 256,
            False,
        ),  # <=256 char value should work.
        ("ok", "a" * 257, True),  # >256 char value should fail.
        ("aWs:not-allowed", "ok", True),  # 'aws:' prefix should not be allowed as key
        ("ok", "AWS:not-allowed", True),  # 'aws:' prefix should not be allowed as value
        (
            "ok-aws:",
            "middleaWs:not-allowed",
            False,
        ),  # 'aws:' itself is not a restricted pattern
    ],
)
def test_validate_aws_tag(key, value, should_raise):
    did_raise = False
    try:
        validate_aws_tag(key, value)
    except Exception as e:
        did_raise = True

    assert did_raise == should_raise


@pytest.mark.parametrize(
    "key, value, expected_prefix",
    [
        ("#not-permitted", "ok", "Key *#not-permitted* is not permitted."),
        ("ok", "#not-permitted", "Value *#not-permitted* is not permitted."),
    ],
)
def test_validate_aws_tag_not_permitted_message(key, value, expected_prefix):
    with pytest.raises(MetaflowException) as exc_info:
        validate_aws_tag(key, value)

    assert str(exc_info.value).startswith(expected_prefix)
