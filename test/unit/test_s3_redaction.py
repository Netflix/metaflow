import json
import subprocess

import pytest

from metaflow.plugins.datatools.s3 import s3 as s3_mod
from metaflow.plugins.datatools.s3 import s3op
from metaflow.plugins.datatools.s3.s3 import (
    S3,
    _REDACTED,
    _redact_s3_cmdline,
    _redact_session_vars_from_text,
)
from metaflow.plugins.datatools.s3.s3util import TRANSIENT_RETRY_START_LINE


@pytest.mark.parametrize(
    "cmdline, expected",
    [
        (
            [
                "python",
                "s3op.py",
                "get",
                "--s3sessionvars",
                json.dumps(
                    {
                        "AWS_ACCESS_KEY_ID": "AKIAFAKE",
                        "AWS_SECRET_ACCESS_KEY": "super-secret",
                        "AWS_SESSION_TOKEN": "tok-123",
                    }
                ),
            ],
            [
                "python",
                "s3op.py",
                "get",
                "--s3sessionvars",
                json.dumps(
                    {
                        "AWS_ACCESS_KEY_ID": _REDACTED,
                        "AWS_SECRET_ACCESS_KEY": _REDACTED,
                        "AWS_SESSION_TOKEN": _REDACTED,
                    }
                ),
            ],
        ),
        (
            [
                "python",
                "s3op.py",
                "put",
                "--s3sessionvars=" + json.dumps({"token": "secret-val"}),
            ],
            [
                "python",
                "s3op.py",
                "put",
                "--s3sessionvars=" + json.dumps({"token": _REDACTED}),
            ],
        ),
        (
            ["python", "s3op.py", "get", "--s3sessionvars", "{}"],
            ["python", "s3op.py", "get", "--s3sessionvars", "{}"],
        ),
        (
            ["python", "s3op.py", "get", "--s3sessionvars", "{not-json"],
            ["python", "s3op.py", "get", "--s3sessionvars", _REDACTED],
        ),
        (
            ["python", "s3op.py", "get", "--s3sessionvars", "[1, 2]"],
            ["python", "s3op.py", "get", "--s3sessionvars", _REDACTED],
        ),
        (
            ["python", "s3op.py", "get", "--s3sessionvars"],
            ["python", "s3op.py", "get", "--s3sessionvars"],
        ),
        (
            ["python", "s3op.py", "get", "--inputs", "in.txt"],
            ["python", "s3op.py", "get", "--inputs", "in.txt"],
        ),
        (
            [
                "python",
                "s3op.py",
                "get",
                "--s3role",
                "arn:aws:iam::123456789012:role/test",
                "--s3sessionvars",
                json.dumps({"AWS_SECRET_ACCESS_KEY": "super-secret"}),
                "--s3clientparams",
                json.dumps({"endpoint_url": "http://localhost:9000"}),
                "--inputs",
                "in.txt",
                "--recursive",
            ],
            [
                "python",
                "s3op.py",
                "get",
                "--s3role",
                "arn:aws:iam::123456789012:role/test",
                "--s3sessionvars",
                json.dumps({"AWS_SECRET_ACCESS_KEY": _REDACTED}),
                "--s3clientparams",
                json.dumps({"endpoint_url": "http://localhost:9000"}),
                "--inputs",
                "in.txt",
                "--recursive",
            ],
        ),
    ],
)
def test_redact_s3_cmdline(cmdline, expected):
    original = list(cmdline)
    result = _redact_s3_cmdline(cmdline)
    assert result == expected
    assert cmdline == original


@pytest.mark.parametrize(
    "text, session_vars, expected",
    [
        (
            "failed with super-secret and tok-123",
            {
                "AWS_SECRET_ACCESS_KEY": "super-secret",
                "AWS_SESSION_TOKEN": "tok-123",
            },
            f"failed with {_REDACTED} and {_REDACTED}",
        ),
        (
            "raw json: " + json.dumps({"AWS_SECRET_ACCESS_KEY": "super-secret"}),
            {"AWS_SECRET_ACCESS_KEY": "super-secret"},
            f"raw json: {_REDACTED}",
        ),
        (
            "token=secret12345",
            {"token": "secret1", "session_token": "secret12345"},
            f"token={_REDACTED}",
        ),
        (
            "AccessDenied in us-east-1 (prod) using super-secret",
            {
                "AWS_DEFAULT_REGION": "us-east-1",
                "profile": "prod",
                "AWS_SECRET_ACCESS_KEY": "super-secret",
            },
            f"AccessDenied in us-east-1 (prod) using {_REDACTED}",
        ),
        (
            "s3://bucket/key failed with super-secret",
            {"key": "s3", "AWS_SECRET_ACCESS_KEY": "super-secret"},
            f"s3://bucket/key failed with {_REDACTED}",
        ),
        (
            "compact="
            + json.dumps(
                {"AWS_DEFAULT_REGION": "us-east-1", "AWS_SECRET_ACCESS_KEY": "sec"},
                separators=(",", ":"),
            ),
            {"AWS_DEFAULT_REGION": "us-east-1", "AWS_SECRET_ACCESS_KEY": "sec"},
            f"compact={_REDACTED}",
        ),
        (
            "python_repr="
            + repr(
                {
                    "AWS_DEFAULT_REGION": "us-east-1",
                    "AWS_SECRET_ACCESS_KEY": "super-secret",
                }
            ),
            {
                "AWS_DEFAULT_REGION": "us-east-1",
                "AWS_SECRET_ACCESS_KEY": "super-secret",
            },
            f"python_repr={_REDACTED}",
        ),
        (
            "json_escaped: " + json.dumps('sec"ret\\val')[1:-1],
            {"AWS_SECRET_ACCESS_KEY": 'sec"ret\\val'},
            f"json_escaped: {_REDACTED}",
        ),
        (
            "py_escaped: " + repr("sec'ret\\val")[1:-1],
            {"AWS_SECRET_ACCESS_KEY": "sec'ret\\val"},
            f"py_escaped: {_REDACTED}",
        ),
        (
            "us-east-1 failed with nested-secret-val",
            {
                "secret_key": [None, None, "nested-secret-val", None],
                "region": [None, None, "us-east-1", None],
            },
            f"us-east-1 failed with {_REDACTED}",
        ),
        (
            "us-east-1 failed with deep-token-99",
            {"provider": {"token": "deep-token-99", "region": "us-east-1"}},
            f"us-east-1 failed with {_REDACTED}",
        ),
        (
            "ordinary error message",
            None,
            "ordinary error message",
        ),
        (
            "ordinary error message",
            {},
            "ordinary error message",
        ),
        (
            "message with None True 123 and empty",
            {"a": "", "b": None, "c": True, "d": 123},
            "message with None True 123 and empty",
        ),
        (
            "clean stderr message",
            {"AWS_SECRET_ACCESS_KEY": "super-secret"},
            "clean stderr message",
        ),
    ],
)
def test_redact_session_vars_from_text(text, session_vars, expected):
    assert _redact_session_vars_from_text(text, session_vars) == expected


def test_s3op_with_retries_redacts_debug_log_and_preserves_subprocess_args(
    mocker, tmp_path
):
    session_vars = {
        "AWS_ACCESS_KEY_ID": "AKIAFAKE",
        "AWS_SECRET_ACCESS_KEY": "super-secret",
        "AWS_SESSION_TOKEN": "tok-123",
    }
    raw_session_vars = json.dumps(session_vars)
    input_file = tmp_path / "inputs.txt"
    input_file.write_text("s3://bucket/key\n", encoding="utf-8")

    mock_debug = mocker.patch.object(s3_mod.debug, "s3client_exec")
    mock_check_output = mocker.patch.object(
        s3_mod.subprocess, "check_output", return_value=b""
    )

    with S3(session_vars=session_vars) as s3:
        out_lines, err_out, err_code = s3._s3op_with_retries(
            "get", inputs=str(input_file)
        )

    assert out_lines == []
    assert err_out is None
    assert err_code is None

    mock_debug.assert_called_once()
    logged_cmd = mock_debug.call_args[0][0]
    assert "--s3sessionvars" in logged_cmd
    logged_value = logged_cmd[logged_cmd.index("--s3sessionvars") + 1]
    assert json.loads(logged_value) == {k: _REDACTED for k in session_vars}
    for secret in session_vars.values():
        assert secret not in " ".join(logged_cmd)

    mock_check_output.assert_called_once()
    actual_cmd = mock_check_output.call_args[0][0]
    assert "--s3sessionvars" in actual_cmd
    actual_value = actual_cmd[actual_cmd.index("--s3sessionvars") + 1]
    assert actual_value == raw_session_vars


def test_s3op_with_retries_redacts_debug_log_on_transient_retries(mocker, tmp_path):
    session_vars = {
        "AWS_SECRET_ACCESS_KEY": "super-secret",
        "AWS_SESSION_TOKEN": "tok-123",
    }
    raw_session_vars = json.dumps(session_vars)
    input_file = tmp_path / "inputs.txt"
    input_file.write_text("0 s3://bucket/key\n", encoding="utf-8")

    attempts = {"count": 0}

    def fake_check_output(cmd, **kwargs):
        attempts["count"] += 1
        if attempts["count"] == 1:
            stderr_file = kwargs["stderr"]
            retry_payload = (
                f"{TRANSIENT_RETRY_START_LINE}\n"
                f"{json.dumps({'url': 's3://bucket/key'})}\n"
            ).encode("utf-8")
            stderr_file.write(retry_payload)
            stderr_file.flush()
            raise subprocess.CalledProcessError(s3op.ERROR_TRANSIENT, cmd, output=b"")
        return b""

    mock_debug = mocker.patch.object(s3_mod.debug, "s3client_exec")
    mock_check_output = mocker.patch.object(
        s3_mod.subprocess, "check_output", side_effect=fake_check_output
    )

    with S3(session_vars=session_vars) as s3:
        mocker.patch.object(s3, "_jitter_sleep")
        _, err_out, err_code = s3._s3op_with_retries("get", inputs=str(input_file))

    assert err_out is None
    assert err_code is None
    assert mock_check_output.call_count == 2

    cmd_debug_calls = [
        call[0][0] for call in mock_debug.call_args_list if isinstance(call[0][0], list)
    ]
    assert len(cmd_debug_calls) == 2
    for logged_cmd in cmd_debug_calls:
        logged_str = " ".join(logged_cmd)
        assert _REDACTED in logged_str
        assert "super-secret" not in logged_str
        assert "tok-123" not in logged_str

    for call in mock_check_output.call_args_list:
        actual_cmd = call[0][0]
        assert actual_cmd[actual_cmd.index("--s3sessionvars") + 1] == raw_session_vars


def test_s3op_with_retries_redacts_secrets_from_stderr_on_failure(mocker, tmp_path):
    session_vars = {
        "AWS_SECRET_ACCESS_KEY": "super-secret",
        "AWS_SESSION_TOKEN": "tok-123",
    }
    input_file = tmp_path / "inputs.txt"
    input_file.write_text("s3://bucket/key\n", encoding="utf-8")

    def fake_check_output(cmd, **kwargs):
        stderr_file = kwargs["stderr"]
        stderr_file.write(b"Error using super-secret and tok-123\n")
        stderr_file.flush()
        raise subprocess.CalledProcessError(1, cmd, output=b"")

    mocker.patch.object(s3_mod.debug, "s3client_exec")
    mocker.patch.object(
        s3_mod.subprocess, "check_output", side_effect=fake_check_output
    )

    with S3(session_vars=session_vars) as s3:
        _, err_out, err_code = s3._s3op_with_retries("get", inputs=str(input_file))

    assert err_code == 1
    assert err_out is not None
    assert _REDACTED in err_out
    assert "super-secret" not in err_out
    assert "tok-123" not in err_out
