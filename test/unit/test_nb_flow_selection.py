import ast
import os
import sys
import types
from unittest.mock import patch

import pytest

from metaflow import FlowSpec, step
from metaflow.exception import MetaflowException
from metaflow.runner.click_api import (
    _selected_flow_names,
    extract_flow_class_from_file,
    register_flow_selection,
    unregister_flow_selection,
)
from metaflow.runner.nbdeploy import NBDeployer
from metaflow.runner.nbrun import NBRunner
from metaflow.runner.utils import _statement_end_lineno, format_flowfile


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


def test_extract_flow_class_from_file_uses_registered_selection(tmp_path):
    class FlowB(FlowSpec):
        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    two_file = tmp_path / "two_flows.py"
    two_file.write_text(format_flowfile(TWO_FLOWS_CELL, flow=FlowB))

    with pytest.raises(MetaflowException, match="Multiple FlowSpec classes found"):
        extract_flow_class_from_file(str(two_file))

    register_flow_selection(str(two_file), "FlowB")
    try:
        assert extract_flow_class_from_file(str(two_file)).__name__ == "FlowB"
        register_flow_selection(str(two_file), "Missing")
        with pytest.raises(
            MetaflowException, match="No FlowSpec class named 'Missing'"
        ):
            extract_flow_class_from_file(str(two_file))
    finally:
        unregister_flow_selection(str(two_file))

    with pytest.raises(MetaflowException, match="Multiple FlowSpec classes found"):
        extract_flow_class_from_file(str(two_file))


def test_nbrunner_and_nbdeployer_write_and_discover_selected_flow(tmp_path):
    class FlowB(FlowSpec):
        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    class TrainFlow(FlowSpec):
        @step
        def start(self):
            pass

    for cell_code, flow_cls in (
        (TWO_FLOWS_CELL, FlowB),
        (INHERITED_FLOW_CELL, TrainFlow),
    ):
        fake_ipython = _fake_ipython_module(cell_code)
        with patch.dict(sys.modules, {"IPython": fake_ipython}):
            nb_runner = NBRunner(flow_cls, base_dir=str(tmp_path), pylint=False)
            try:
                assert nb_runner.runner.api()._flow_cls.__name__ == flow_cls.__name__
                with open(nb_runner.tmp_flow_file.name) as f:
                    content = f.read()
                assert content.endswith(
                    f"if __name__ == '__main__':\n    {flow_cls.__name__}()"
                )
                assert (
                    os.path.abspath(nb_runner.tmp_flow_file.name)
                    in _selected_flow_names
                )
            finally:
                nb_runner.cleanup()
            assert (
                os.path.abspath(nb_runner.tmp_flow_file.name)
                not in _selected_flow_names
            )

            nb_deployer = NBDeployer(flow_cls, base_dir=str(tmp_path))
            try:
                deployer_impl = nb_deployer.deployer.argo_workflows()
                assert deployer_impl.api()._flow_cls.__name__ == flow_cls.__name__
                assert deployer_impl.flow_file == nb_deployer.flow_file
                assert os.path.abspath(nb_deployer.flow_file) in _selected_flow_names
            finally:
                nb_deployer.cleanup()
            assert os.path.abspath(nb_deployer.flow_file) not in _selected_flow_names


def test_statement_end_lineno_python37_fallback():
    cell_lines = TWO_FLOWS_CELL.splitlines()
    body = ast.parse(TWO_FLOWS_CELL).body

    class _NoEndLineno:
        def __init__(self, node):
            self.lineno = node.lineno

    wrapped_body = []
    wrapped_targets = []
    for stmt in body:
        if isinstance(stmt, ast.ClassDef):
            proxy = _NoEndLineno(stmt)
            wrapped_body.append(proxy)
            wrapped_targets.append(proxy)
        else:
            wrapped_body.append(stmt)

    end_a = _statement_end_lineno(wrapped_targets[0], wrapped_body, len(cell_lines))
    assert "class FlowB" not in "\n".join(cell_lines[:end_a])
    assert "class FlowA(FlowSpec):" in "\n".join(cell_lines[:end_a])

    end_b = _statement_end_lineno(wrapped_targets[1], wrapped_body, len(cell_lines))
    assert "NBRunner" not in "\n".join(cell_lines[:end_b])
    assert "class FlowB(FlowSpec):" in "\n".join(cell_lines[:end_b])
