"""Regression tests for METAFLOW_FLOW_CONFIG_VALUE leakage to child flows (#3589)."""

import json
import os
import subprocess
import sys
import tarfile

import pytest

from metaflow import Config, FlowSpec, step
from metaflow._vendor import click
from metaflow.parameters import flow_context
from metaflow.user_configs.config_options import ConfigInput, ConvertDictOrStr


class SampleKvFlow(FlowSpec):
    config = Config("config", default_value={"table": "DEFAULT"})
    other = Config("other", default_value={"k": "v"})

    @step
    def start(self):
        self.next(self.end)

    @step
    def end(self):
        pass


def _run_process_configs(kv_values, mocker, loaded_configs):
    mocker.patch.object(ConfigInput, "loaded_configs", loaded_configs)
    config_input = ConfigInput(
        req_configs=[],
        defaults={
            "config": ({"table": "DEFAULT"}, False),
            "other": ({"k": "v"}, False),
        },
        parsers={"config": (None, False), "other": (None, False)},
    )
    flow_name = SampleKvFlow.__name__
    converted = {
        k: ConvertDictOrStr.convert_value(v, False) for k, v in kv_values.items()
    }
    with flow_context(SampleKvFlow):
        config_input.process_configs(flow_name, "config", {}, True, "local")
        return config_input.process_configs(
            flow_name, "config_value", converted, True, "local"
        )


@pytest.mark.parametrize(
    ("kv_values", "env_dict", "loaded_configs"),
    [
        (
            {"config": "kv.config"},
            {"config": "kv.config"},
            {"config": ({"table": "PARENT"}, False)},
        ),
        (
            {"config": "kv.config", "other": "kv.other"},
            {"config": "kv.config", "other": "kv.other"},
            {
                "config": ({"table": "PARENT"}, False),
                "other": ({"k": "PARENT_OTHER"}, False),
            },
        ),
    ],
    ids=["single-kv-config", "multiple-kv-configs"],
)
def test_process_configs_clears_kv_env_var(
    monkeypatch, mocker, kv_values, env_dict, loaded_configs
):
    monkeypatch.setenv("METAFLOW_FLOW_CONFIG_VALUE", json.dumps(env_dict))

    result = _run_process_configs(kv_values, mocker, loaded_configs)

    assert result["config"]["table"] == "PARENT"
    assert "METAFLOW_FLOW_CONFIG_VALUE" not in os.environ


@pytest.mark.parametrize(
    "env_value",
    [
        json.dumps({"config": {"table": "USER_ENV"}}),
        json.dumps({"config": "kv.config", "other": {"k": "raw"}}),
        "{}",
        "not-valid-json",
    ],
    ids=[
        "user-dict-env-var",
        "mixed-non-kv-env-var",
        "empty-json-dict",
        "invalid-json",
    ],
)
def test_process_configs_preserves_non_kv_env_var(monkeypatch, mocker, env_value):
    monkeypatch.setenv("METAFLOW_FLOW_CONFIG_VALUE", env_value)

    result = _run_process_configs(
        {"config": "kv.config"},
        mocker,
        {"config": ({"table": "PARENT"}, False)},
    )

    assert result["config"]["table"] == "PARENT"
    assert os.environ.get("METAFLOW_FLOW_CONFIG_VALUE") == env_value


def test_process_configs_does_not_clear_env_var_on_kv_lookup_error(monkeypatch, mocker):
    env_value = json.dumps({"config": "kv.config"})
    monkeypatch.setenv("METAFLOW_FLOW_CONFIG_VALUE", env_value)

    with pytest.raises(click.UsageError, match="Could not find configuration"):
        _run_process_configs({"config": "kv.config"}, mocker, {})

    assert os.environ.get("METAFLOW_FLOW_CONFIG_VALUE") == env_value


CHILD_SAME_NAME_FLOW = """\
import os
from metaflow import Config, FlowSpec, config_expr, environment, step


class ChildSameNameFlow(FlowSpec):
    config = Config("config", default_value={"table": "CHILD_DEFAULT"})

    @environment(vars={"CHILD_EXPR_TABLE": config_expr("config").table})
    @step
    def start(self):
        self.table = self.config.table
        self.expr_table = os.environ["CHILD_EXPR_TABLE"]
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    ChildSameNameFlow()
"""

CHILD_DIFF_NAME_FLOW = """\
from metaflow import Config, FlowSpec, step


class ChildDiffNameFlow(FlowSpec):
    other_cfg = Config("other_cfg", default_value={"table": "DIFF_DEFAULT"})

    @step
    def start(self):
        self.table = self.other_cfg.table
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    ChildDiffNameFlow()
"""

CHILD_NO_CONFIG_FLOW = """\
from metaflow import FlowSpec, step


class ChildNoConfigFlow(FlowSpec):
    @step
    def start(self):
        self.ok = True
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    ChildNoConfigFlow()
"""

PARENT_FLOW = """\
import json
import os
import subprocess
import sys
from metaflow import Config, FlowSpec, Parameter, Runner, config_expr, step


class ParentFlow(FlowSpec):
    config = Config("config", default_value={"table": "PARENT"})
    param_from_config = Parameter(
        "param_from_config", default=config_expr("config").table
    )

    @step
    def start(self):
        results = {
            "parent_table": self.config.table,
            "parent_expr_table": self.param_from_config,
            "env_has_config_value": "METAFLOW_FLOW_CONFIG_VALUE" in os.environ,
        }

        with Runner("child_same.py", show_output=False).run() as r:
            task = r.run["start"].task
            results["same_default"] = (task.data.table, task.data.expr_table, r.status)

        with Runner(
            "child_same.py",
            show_output=False,
            config=[("config", "../child.json")],
        ).run() as r:
            task = r.run["start"].task
            results["same_file"] = (task.data.table, task.data.expr_table, r.status)

        with Runner(
            "child_same.py",
            show_output=False,
            config_value=[("config", {"table": "CHILD_VALUE"})],
        ).run() as r:
            task = r.run["start"].task
            results["same_value"] = (task.data.table, task.data.expr_table, r.status)

        with Runner("child_diff.py", show_output=False).run() as r:
            results["diff_name"] = (r.run["start"].task.data.table, r.status)

        with Runner("child_none.py", show_output=False).run() as r:
            results["no_config"] = (r.run["start"].task.data.ok, r.status)

        # Also verify raw subprocess invocation of a child flow with --config.
        run_id_file = os.path.join(os.getcwd(), "sub_run_id")
        subprocess.run(
            [
                sys.executable,
                "child_same.py",
                "--quiet",
                "--config",
                "config",
                "../child.json",
                "run",
                "--run-id-file",
                run_id_file,
            ],
            check=True,
        )
        from metaflow import Run, namespace

        namespace(None)
        with open(run_id_file, encoding="utf-8") as f:
            sub_run_id = f.read().strip()
        sub_task = Run("ChildSameNameFlow/%s" % sub_run_id)["start"].task
        results["subprocess_file"] = (sub_task.data.table, sub_task.data.expr_table)

        with open("../results.json", "w", encoding="utf-8") as f:
            json.dump(results, f)

        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    ParentFlow()
"""


def test_scheduled_task_does_not_leak_kv_config_to_child_flows(tmp_path):
    (tmp_path / "child.json").write_text(json.dumps({"table": "CHILD_FILE"}))
    (tmp_path / "child_same.py").write_text(CHILD_SAME_NAME_FLOW)
    (tmp_path / "child_diff.py").write_text(CHILD_DIFF_NAME_FLOW)
    (tmp_path / "child_none.py").write_text(CHILD_NO_CONFIG_FLOW)
    (tmp_path / "parent.py").write_text(PARENT_FLOW)

    pod_dir = tmp_path / "pod"
    (pod_dir / ".metaflow").mkdir(parents=True)

    mf_home = tmp_path / "mfhome"
    mf_home.mkdir()
    base_env = {k: v for k, v in os.environ.items() if not k.startswith("METAFLOW_")}
    base_env.update(
        USERNAME="repro",
        METAFLOW_HOME=str(mf_home),
        METAFLOW_DEFAULT_METADATA="local",
        METAFLOW_DEFAULT_DATASTORE="local",
    )

    pkg_path = tmp_path / "pkg.tgz"
    subprocess.run(
        [sys.executable, "parent.py", "--quiet", "package", "save", str(pkg_path)],
        cwd=tmp_path,
        env=base_env,
        check=True,
    )
    with tarfile.open(pkg_path, "r:gz") as tar:
        tar.extractall(pod_dir)

    # Simulate Argo Workflows / Step Functions task environment: unpacked code
    # package on PYTHONPATH and METAFLOW_FLOW_CONFIG_VALUE pointing to kv.<name>.
    sched_env = dict(
        base_env,
        PYTHONPATH=str(pod_dir / ".mf_code"),
        METAFLOW_FLOW_CONFIG_VALUE=json.dumps({"config": "kv.config"}),
    )

    subprocess.run(
        [
            sys.executable,
            "parent.py",
            "--quiet",
            "init",
            "--run-id",
            "r1",
            "--task-id",
            "p",
        ],
        cwd=pod_dir,
        env=sched_env,
        check=True,
    )
    subprocess.run(
        [
            sys.executable,
            "parent.py",
            "--quiet",
            "step",
            "start",
            "--run-id",
            "r1",
            "--task-id",
            "t1",
            "--input-paths",
            "r1/_parameters/p",
        ],
        cwd=pod_dir,
        env=sched_env,
        check=True,
    )

    results = json.loads((tmp_path / "results.json").read_text())
    assert results["parent_table"] == "PARENT"
    assert results["parent_expr_table"] == "PARENT"
    assert results["env_has_config_value"] is False
    assert results["same_default"] == ["CHILD_DEFAULT", "CHILD_DEFAULT", "successful"]
    assert results["same_file"] == ["CHILD_FILE", "CHILD_FILE", "successful"]
    assert results["same_value"] == ["CHILD_VALUE", "CHILD_VALUE", "successful"]
    assert results["diff_name"] == ["DIFF_DEFAULT", "successful"]
    assert results["no_config"] == [True, "successful"]
    assert results["subprocess_file"] == ["CHILD_FILE", "CHILD_FILE"]
