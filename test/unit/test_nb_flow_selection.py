import sys
import types
from unittest.mock import patch

import pytest

from metaflow import FlowSpec, step
from metaflow.runner.nbdeploy import NBDeployer
from metaflow.runner.nbrun import NBRunner
from metaflow.runner.utils import format_flowfile


TWO_FLOWS_CELL = """\
from metaflow import FlowSpec, step

class FlowA(FlowSpec):
    @step
    def start(self):
        self.next(self.end)

    @step
    def end(self):
        pass

class FlowB(FlowSpec):
    @step
    def start(self):
        self.next(self.end)

    @step
    def end(self):
        pass

NBRunner(FlowB).nbrun()
"""

INHERITED_FLOW_CELL = """\
from metaflow import FlowSpec, step

class BaseFlow(FlowSpec):
    @step
    def end(self):
        pass

class TrainFlow(BaseFlow):
    @step
    def start(self):
        self.next(self.end)

NBRunner(TrainFlow).nbrun()
"""


def test_format_flowfile_selects_requested_flow():
    class FlowA(FlowSpec):
        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    class FlowB(FlowSpec):
        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    formatted_a = format_flowfile(TWO_FLOWS_CELL, flow=FlowA)
    assert formatted_a.endswith("if __name__ == '__main__':\n    FlowA()")
    assert "class FlowB" not in formatted_a

    formatted_b = format_flowfile(TWO_FLOWS_CELL, flow=FlowB)
    assert formatted_b.endswith("if __name__ == '__main__':\n    FlowB()")
    assert "class FlowB(FlowSpec):" in formatted_b


def test_format_flowfile_selects_inherited_subclass():
    class BaseFlow(FlowSpec):
        @step
        def end(self):
            pass

    class TrainFlow(BaseFlow):
        @step
        def start(self):
            self.next(self.end)

    formatted = format_flowfile(INHERITED_FLOW_CELL, flow=TrainFlow)
    assert formatted.endswith("if __name__ == '__main__':\n    TrainFlow()")
    assert "class BaseFlow(FlowSpec):" in formatted
    assert "class TrainFlow(BaseFlow):" in formatted


def test_format_flowfile_missing_or_non_flow_raises():
    class MissingFlow(FlowSpec):
        @step
        def start(self):
            pass

    class NotAFlow:
        pass

    with pytest.raises(ModuleNotFoundError):
        format_flowfile(TWO_FLOWS_CELL, flow=MissingFlow)

    with pytest.raises(ModuleNotFoundError):
        format_flowfile(TWO_FLOWS_CELL, flow=NotAFlow)


def _fake_ipython_module(cell_code):
    class _HistoryManager:
        input_hist_raw = [cell_code]

    class _FakeShell:
        history_manager = _HistoryManager()

    mod = types.ModuleType("IPython")
    mod.get_ipython = lambda: _FakeShell()
    return mod


def test_nbrunner_and_nbdeployer_write_selected_flow(tmp_path):
    class FlowA(FlowSpec):
        @step
        def start(self):
            pass

    class FlowB(FlowSpec):
        @step
        def start(self):
            pass

    fake_ipython = _fake_ipython_module(TWO_FLOWS_CELL)
    with patch.dict(sys.modules, {"IPython": fake_ipython}):
        with patch("metaflow.runner.nbrun.Runner") as mock_runner:
            nb_runner = NBRunner(FlowB, base_dir=str(tmp_path))
            try:
                flow_file = mock_runner.call_args.kwargs["flow_file"]
                with open(flow_file) as f:
                    content = f.read()
                assert content.endswith("if __name__ == '__main__':\n    FlowB()")
            finally:
                nb_runner.cleanup()

        with patch("metaflow.runner.nbdeploy.Deployer") as mock_deployer:
            nb_deployer = NBDeployer(FlowB, base_dir=str(tmp_path))
            try:
                flow_file = mock_deployer.call_args.kwargs["flow_file"]
                with open(flow_file) as f:
                    content = f.read()
                assert content.endswith("if __name__ == '__main__':\n    FlowB()")
            finally:
                nb_deployer.cleanup()
