"""The commands that set up a task environment on a remote runtime.

They are joined with ``&&`` and run as one shell line, so a step that fails
must stop the line there. A step that re-opens the chain with ``;`` continues
with whatever state the failed prefix left behind.
"""

import os
import subprocess

from metaflow.metaflow_environment import MetaflowEnvironment

CODE_PACKAGE_URL = "s3://bucket/job.tar"


def _run(commands, tmp_path):
    return subprocess.run(
        ["bash", "-c", " && ".join(commands)],
        capture_output=True,
        text=True,
        env=dict(
            os.environ,
            MFLOG_STDOUT=str(tmp_path / "mflog.stdout"),
            # Keep the run offline: without this the dependency install in front
            # of the steps under test would reach out to the package index.
            METAFLOW_SKIP_INSTALL_DEPENDENCIES="1",
        ),
    )


def _environment():
    return MetaflowEnvironment(None)


def test_a_failed_setup_step_stops_the_command_line(tmp_path):
    """A broken setup step must not fall through to the download loop.

    When the dependency install or the working directory cannot be prepared,
    the loop used to run anyway with an unset counter, so the log showed
    ``[: -le: unary operator expected`` instead of the step that actually
    failed.
    """
    commands = _environment().get_package_commands(CODE_PACKAGE_URL, "s3", None)

    # Fail the first step that prepares the working directory, the way a broken
    # entrypoint does when it cannot set the task up.
    commands = ["false" if c.startswith("mkdir metaflow") else c for c in commands]

    result = _run(commands, tmp_path)

    assert "unary operator expected" not in result.stderr
    assert result.returncode != 0


def test_the_download_loop_still_runs_when_setup_succeeds(tmp_path):
    """The loop must still download and break out on the first success."""
    env = _environment()
    commands = env.get_package_commands(CODE_PACKAGE_URL, "s3", None)

    download = env._get_download_code_package_cmd(CODE_PACKAGE_URL, "s3")
    loop = next(c for c in commands if c.startswith("i=0"))

    # Stand in for a reachable code package: the loop should break on the first
    # attempt rather than sleeping and retrying.
    result = subprocess.run(
        # The loop uses the mflog shell function defined by the first command.
        ["bash", "-c", " && ".join([commands[0], loop.replace(download, "true")])],
        capture_output=True,
        text=True,
        env=dict(os.environ, MFLOG_STDOUT=str(tmp_path / "mflog.stdout")),
    )

    assert result.returncode == 0
    assert "Downloading code package..." in result.stdout
    assert "Code package downloaded." in result.stdout
