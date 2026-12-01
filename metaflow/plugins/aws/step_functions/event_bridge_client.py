import base64
import json
from hashlib import sha1

from metaflow.util import to_bytes, to_unicode


def _is_access_denied(exc):
    return getattr(exc, "response", {}).get("Error", {}).get("Code") in (
        "AccessDeniedException",
        "AccessDenied",
        "UnauthorizedOperation",
    )


def _ignore_missing(fn, not_found_exc, ignore_access_denied=False):
    """Run an AWS cleanup call, returning None when the resource does not exist."""
    try:
        return fn()
    except not_found_exc:
        return None
    except Exception as e:
        if ignore_access_denied and _is_access_denied(e):
            return None
        raise


class EventBridgeClient(object):
    def __init__(self, name):
        from ..aws_client import get_aws_client

        self._client = get_aws_client("events")
        self._scheduler_client = None
        self.name = format(name)
        self._cron = None
        self._timezone = None
        self._role_arn = None
        self._state_machine_arn = None

    @property
    def _scheduler(self):
        if self._scheduler_client is None:
            from ..aws_client import get_aws_client

            self._scheduler_client = get_aws_client("scheduler")
        return self._scheduler_client

    def cron(self, cron):
        self._cron = cron
        return self

    def timezone(self, timezone):
        self._timezone = timezone
        return self

    def role_arn(self, role_arn):
        self._role_arn = role_arn
        return self

    def state_machine_arn(self, state_machine_arn):
        self._state_machine_arn = state_machine_arn
        return self

    def schedule(self):
        if not self._cron:
            # reset the schedule
            self._disable()
        elif self._timezone:
            self._set_scheduler()
            # Avoid duplicate triggers if the flow previously used a UTC rule.
            self._delete_rule(ignore_access_denied=True)
        else:
            self._set()
            # Avoid duplicate triggers if the flow previously used a timezone schedule.
            self._delete_scheduler(ignore_access_denied=True)
        return self.name

    def _disable(self):
        _ignore_missing(
            lambda: self._client.disable_rule(Name=self.name),
            self._client.exceptions.ResourceNotFoundException,
        )
        self._delete_scheduler(ignore_access_denied=True)

    def _set(self):
        # Generate a new rule or update existing rule.
        self._client.put_rule(
            Name=self.name,
            ScheduleExpression="cron(%s)" % self._cron,
            Description="Metaflow generated rule for %s" % self.name,
            State="ENABLED",
        )
        # Assign AWS Step Functions ARN to the rule as a target.
        self._client.put_targets(
            Rule=self.name,
            Targets=[
                {
                    "Id": self.name,
                    "Arn": self._state_machine_arn,
                    # Set input parameters to empty.
                    "Input": json.dumps({"Parameters": json.dumps({})}),
                    "RoleArn": self._role_arn,
                }
            ],
        )

    def _set_scheduler(self):
        params = {
            "Name": self.name,
            "ScheduleExpression": "cron(%s)" % self._cron,
            "ScheduleExpressionTimezone": self._timezone,
            "FlexibleTimeWindow": {"Mode": "OFF"},
            "Description": "Metaflow generated schedule for %s" % self.name,
            "State": "ENABLED",
            "Target": {
                "Arn": self._state_machine_arn,
                # Set input parameters to empty.
                "Input": json.dumps({"Parameters": json.dumps({})}),
                "RoleArn": self._role_arn,
            },
        }
        try:
            self._scheduler.create_schedule(**params)
        except self._scheduler.exceptions.ConflictException:
            self._scheduler.update_schedule(**params)

    def _delete_rule(self, ignore_access_denied=False):
        def _remove():
            response = self._client.remove_targets(
                Rule=self.name,
                Ids=[self.name],
            )
            if response.get("FailedEntryCount", 0) > 0:
                raise RuntimeError("Failed to remove targets from rule %s" % self.name)
            return self._client.delete_rule(Name=self.name)

        return _ignore_missing(
            _remove,
            self._client.exceptions.ResourceNotFoundException,
            ignore_access_denied=ignore_access_denied,
        )

    def _delete_scheduler(self, ignore_access_denied=False):
        return _ignore_missing(
            lambda: self._scheduler.delete_schedule(Name=self.name),
            self._scheduler.exceptions.ResourceNotFoundException,
            ignore_access_denied=ignore_access_denied,
        )

    def delete(self):
        rule_deleted = self._delete_rule()
        scheduler_deleted = self._delete_scheduler(ignore_access_denied=True)
        return rule_deleted or scheduler_deleted


def format(name):
    # AWS Event Bridge has a limit of 64 chars for rule names.
    # We truncate the rule name if the computed name is greater
    # than 64 chars and append a hashed suffix to ensure uniqueness.
    if len(name) > 64:
        name_hash = to_unicode(base64.b32encode(sha1(to_bytes(name)).digest()))[
            :16
        ].lower()
        # construct an 64 character long rule name
        return "%s-%s" % (name[:47], name_hash)
    else:
        return name
