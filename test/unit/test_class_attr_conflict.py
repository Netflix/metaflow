import os
import subprocess
import sys

import pytest

from metaflow import Config, FlowSpec, IncludeFile, Parameter, step
from metaflow.lint import LintWarn, linter

# ---------------------------------------------------------------------------
# Direct lint checks for class-level attribute & Parameter conflicts
# ---------------------------------------------------------------------------


def test_class_attr_assigned_in_start_raises_lint_warn():
    class ConflictStartFlow(FlowSpec):
        myval = 1

        @step
        def start(self):
            self.myval = 5
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(ConflictStartFlow._graph)

    msg = str(exc_info.value)
    assert "start" in msg
    assert "self.myval" in msg
    assert "class-level attribute" in msg
    assert exc_info.value.line_no == ConflictStartFlow._graph["start"].func_lineno + 1


def test_class_attr_assigned_in_end_raises_lint_warn():
    class ConflictEndFlow(FlowSpec):
        myval = 1

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            self.myval = 5

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(ConflictEndFlow._graph)

    msg = str(exc_info.value)
    assert "end" in msg
    assert "self.myval" in msg
    assert exc_info.value.line_no == ConflictEndFlow._graph["end"].func_lineno + 1


def test_parameter_assigned_in_step_raises_lint_warn():
    class ParamConflictFlow(FlowSpec):
        alpha = Parameter("alpha", default=1)

        @step
        def start(self):
            self.alpha = 10
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(ParamConflictFlow._graph)

    msg = str(exc_info.value)
    assert "start" in msg
    assert "self.alpha" in msg
    assert "Parameter" in msg


def test_include_file_assigned_in_step_raises_lint_warn():
    class IncludeConflictFlow(FlowSpec):
        data_file = IncludeFile("data_file", default="data.txt")

        @step
        def start(self):
            self.data_file = "other"
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(IncludeConflictFlow._graph)

    assert "self.data_file" in str(exc_info.value)


def test_config_assigned_in_step_raises_lint_warn():
    class ConfigConflictFlow(FlowSpec):
        cfg = Config("cfg", default_value={"k": "v"})

        @step
        def start(self):
            self.cfg = {"k": "v2"}
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(ConfigConflictFlow._graph)

    assert "self.cfg" in str(exc_info.value)


def test_inherited_class_attr_conflict_raises_lint_warn():
    class BaseFlow(FlowSpec):
        shared_const = 42

    class ChildConflictFlow(BaseFlow):
        @step
        def start(self):
            self.shared_const = 99
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(ChildConflictFlow._graph)

    assert "self.shared_const" in str(exc_info.value)


@pytest.mark.parametrize(
    "body_line",
    [
        "self.myval += 1",
        "self.myval: int = 5",
        "other, self.myval = 1, 2",
        "for self.myval in [1, 2]:\n            pass",
        "del self.myval",
    ],
    ids=["augassign", "annassign", "unpack", "for_target", "delete"],
)
def test_various_assignment_forms_raise_lint_warn(body_line, tmp_path):
    flow_file = tmp_path / "assignment_forms_flow.py"
    flow_file.write_text(
        "from metaflow import FlowSpec, step\n\n"
        "class AssignmentFormFlow(FlowSpec):\n"
        "    myval = 1\n\n"
        "    @step\n"
        "    def start(self):\n"
        f"        {body_line}\n"
        "        self.next(self.end)\n\n"
        "    @step\n"
        "    def end(self):\n"
        "        pass\n\n"
        "if __name__ == '__main__':\n"
        "    AssignmentFormFlow()\n"
    )
    res = subprocess.run(
        [sys.executable, str(flow_file), "--no-pylint", "check"],
        capture_output=True,
        text=True,
    )
    assert res.returncode != 0
    assert "self.myval" in res.stderr + res.stdout


def test_non_matching_except_does_not_suppress_lint_warn():
    class WrongExceptFlow(FlowSpec):
        myval = 1

        @step
        def start(self):
            try:
                self.myval = 5
            except ValueError:
                pass
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(WrongExceptFlow._graph)

    assert "self.myval" in str(exc_info.value)


def test_custom_self_arg_name_raises_lint_warn():
    class CustomSelfFlow(FlowSpec):
        myval = 1

        @step
        def start(this):
            this.myval = 5
            this.next(this.end)

        @step
        def end(this):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(CustomSelfFlow._graph)

    assert "self.myval" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Valid patterns that must NOT be flagged
# ---------------------------------------------------------------------------


def test_valid_reads_and_non_conflicting_assignments_pass():
    class ValidFlow(FlowSpec):
        myval = 1
        _private = 2
        alpha = Parameter("alpha", default=3)

        @property
        def derived(self):
            return self.myval

        @derived.setter
        def derived(self, val):
            self.computed = val

        class InnerHelper:
            pass

        @staticmethod
        def util_fn():
            return 10

        @step
        def start(self):
            read_val = self.myval + self.alpha
            self.artifact = read_val
            self._private = 99
            self.derived = 123
            self.myval: int  # bare annotation without assignment

            class LocalObj:
                def __init__(self):
                    self.myval = 10

            def inner(self):
                self.myval = 20

            self.next(self.end)

        @step
        def end(self):
            pass

    linter.run_checks(ValidFlow._graph)


def test_try_except_attribute_error_is_allowed():
    import builtins  # noqa: F401

    class RuntimeCheckFlow(FlowSpec):
        myval = 1
        alpha = Parameter("alpha", default=2)

        @step
        def start(self):
            try:
                self.myval = 5
            except AttributeError:
                pass
            try:
                self.myval = 5
            except builtins.AttributeError:
                pass
            try:
                self.alpha = 6
            except (TypeError, builtins.AttributeError):
                pass
            self.next(self.end)

        @step
        def end(self):
            pass

    linter.run_checks(RuntimeCheckFlow._graph)


def test_comprehension_target_assignment_is_flagged():
    class ComprehensionConflictFlow(FlowSpec):
        myval = 1

        @step
        def start(self):
            _ = [self.myval for self.myval in [1, 2]]
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(LintWarn) as exc_info:
        linter.run_checks(ComprehensionConflictFlow._graph)

    assert "self.myval" in str(exc_info.value)


def test_comprehension_shadowing_self_is_allowed():
    class _Holder:
        myval = 0

    class ComprehensionShadowFlow(FlowSpec):
        myval = 1

        @step
        def start(self):
            holder = _Holder()
            objs = [holder]
            _ = [self.myval for self in objs for self.myval in [1, 2]]
            _ = [0 for self, self.myval in [(holder, 1)]]
            _ = (lambda self: [0 for self.myval in [1]])(holder)
            _ = [[y for self.myval in [1] for y in [2]] for self in objs]
            self.next(self.end)

        @step
        def end(self):
            pass

    linter.run_checks(ComprehensionShadowFlow._graph)


# ---------------------------------------------------------------------------
# End-to-end CLI execution checks
# ---------------------------------------------------------------------------


def test_cli_run_fails_before_workflow_starts(tmp_path):
    flow_file = tmp_path / "conflict_flow.py"
    flow_file.write_text(
        "from metaflow import FlowSpec, step\n\n"
        "class ConflictCliFlow(FlowSpec):\n"
        "    myval = 1\n\n"
        "    @step\n"
        "    def start(self):\n"
        "        self.next(self.end)\n\n"
        "    @step\n"
        "    def end(self):\n"
        "        self.myval = 5\n\n"
        "if __name__ == '__main__':\n"
        "    ConflictCliFlow()\n"
    )
    env = {
        **os.environ,
        "METAFLOW_DATASTORE_SYSROOT_LOCAL": str(tmp_path),
        "METAFLOW_HOME": str(tmp_path / "mf_home"),
    }
    res = subprocess.run(
        [sys.executable, str(flow_file), "--no-pylint", "run"],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(tmp_path),
    )
    combined = res.stdout + res.stderr
    assert res.returncode != 0
    assert "Validity checker found an issue" in combined
    assert "self.myval" in combined
    assert "Workflow starting" not in combined


def test_runtime_setter_names_attribute_when_hit_via_helper(tmp_path):
    flow_file = tmp_path / "helper_conflict_flow.py"
    flow_file.write_text(
        "from metaflow import FlowSpec, step\n\n"
        "class HelperConflictFlow(FlowSpec):\n"
        "    myval = 1\n\n"
        "    def _mutate(self):\n"
        "        self.myval = 5\n\n"
        "    @step\n"
        "    def start(self):\n"
        "        self._mutate()\n"
        "        self.next(self.end)\n\n"
        "    @step\n"
        "    def end(self):\n"
        "        pass\n\n"
        "if __name__ == '__main__':\n"
        "    HelperConflictFlow()\n"
    )
    env = {
        **os.environ,
        "METAFLOW_DATASTORE_SYSROOT_LOCAL": str(tmp_path),
        "METAFLOW_HOME": str(tmp_path / "mf_home"),
    }
    res = subprocess.run(
        [sys.executable, str(flow_file), "--no-pylint", "run"],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(tmp_path),
    )
    combined = res.stdout + res.stderr
    assert res.returncode != 0
    assert "Flow level attributes and Parameters are not modifiable" in combined
    assert "self.myval" in combined
