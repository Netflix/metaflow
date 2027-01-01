import asyncio
import sys

import pytest

from metaflow.runner.subprocess_manager import CommandManager, LogReadTimeoutError

TIMEOUT = 3


async def _stream(code, consumer_delay):
    manager = CommandManager([sys.executable, "-u", "-c", code])
    await manager.async_run()
    lines = []
    timed_out = False
    try:
        async for _, line in manager.stream_log("stdout", timeout_per_line=TIMEOUT):
            lines.append(line)
            await asyncio.sleep(consumer_delay)
    except LogReadTimeoutError:
        timed_out = True
    finally:
        if manager.process.returncode is None:
            manager.process.kill()
        await manager.process.wait()
        manager.cleanup()
    return lines, timed_out


@pytest.mark.parametrize(
    "code, consumer_delay, expected_lines, expected_timeout",
    [
        (
            "import time\nfor i in range(5): print(i); time.sleep(0.8)",
            0,
            ["0", "1", "2", "3", "4"],
            False,
        ),
        ("import time\nprint('a'); time.sleep(60)", 0, ["a"], True),
        ("import time\nprint('a'); time.sleep(5); print('b')", 3.5, ["a", "b"], False),
    ],
    ids=["timeout_is_per_line", "no_line_in_time", "slow_consumer_not_counted"],
)
def test_stream_log_timeout_per_line(
    code, consumer_delay, expected_lines, expected_timeout
):
    assert asyncio.run(_stream(code, consumer_delay)) == (
        expected_lines,
        expected_timeout,
    )
