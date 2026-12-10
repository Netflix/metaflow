import base64
import json
import zlib

import pytest

from metaflow._vendor.click.testing import CliRunner
from metaflow.cmd import configure_cmd

EXISTING = {"METAFLOW_DEFAULT_DATASTORE": "s3"}
NEW = {"METAFLOW_DEFAULT_DATASTORE": "local"}


@pytest.fixture
def config_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(configure_cmd, "METAFLOW_CONFIGURATION_DIR", str(tmp_path))
    (tmp_path / "config.json").write_text(json.dumps(EXISTING))
    return tmp_path


def read_config(config_dir):
    return json.loads((config_dir / "config.json").read_text())


@pytest.mark.parametrize(
    "answer, expected",
    [("n\n", EXISTING), ("\n", EXISTING), ("y\n", NEW)],
    ids=["no", "enter-defaults-to-no", "yes"],
)
def test_import_respects_overwrite_answer(config_dir, answer, expected):
    new_config = config_dir / "new.json"
    new_config.write_text(json.dumps(NEW))

    CliRunner().invoke(
        configure_cmd.cli,
        ["configure", "import", "--profile", "", str(new_config)],
        input=answer,
        catch_exceptions=False,
    )

    assert read_config(config_dir) == expected


def test_sandbox_keeps_config_when_declined(config_dir):
    magic = base64.b64encode(zlib.compress(json.dumps(NEW).encode())).decode()

    CliRunner().invoke(
        configure_cmd.cli,
        ["configure", "sandbox"],
        input="n\n%s\n" % magic,
        catch_exceptions=False,
    )

    assert read_config(config_dir) == EXISTING


def test_kubernetes_stops_on_local_datastore(config_dir, mocker):
    (config_dir / "config.json").write_text(json.dumps(NEW))
    for name in (
        "check_kubernetes_client",
        "check_kubernetes_config",
        "configure_kubernetes",
    ):
        mocker.patch.object(configure_cmd, name, return_value={})
    persist_env = mocker.patch.object(configure_cmd, "persist_env")

    result = CliRunner().invoke(
        configure_cmd.cli,
        ["configure", "kubernetes"],
        input="y\nn\nn\n",
        catch_exceptions=False,
    )

    assert "Cannot run Kubernetes with local datastore" in result.output
    assert result.exit_code != 0
    persist_env.assert_not_called()
