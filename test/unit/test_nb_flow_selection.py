import sys
import types
from unittest.mock import patch

import pytest

from metaflow import Deployer, FlowSpec, Runner, step
from metaflow.exception import MetaflowException
from metaflow.runner.click_api import extract_flow_class_from_file
from metaflow.runner.nbdeploy import NBDeployer
from metaflow.runner.nbrun import NBRunner
from metaflow.runner.utils import format_flowfile


TWO_FLOWS_CELL = """\
from metaflow import Deployer, FlowSpec, Runner, step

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
from metaflow import Deployer, FlowSpec, Runner, step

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


def test_extract_flow_class_from_file_with_flow_name(tmp_path):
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

    two_file = tmp_path / "two_flows.py"
    two_file.write_text(format_flowfile(TWO_FLOWS_CELL, flow=FlowB))

    with pytest.raises(MetaflowException, match="Multiple FlowSpec classes found"):
        extract_flow_class_from_file(str(two_file))

    assert (
        extract_flow_class_from_file(str(two_file), flow_name="FlowB").__name__
        == "FlowB"
    )
    assert (
        extract_flow_class_from_file(str(two_file), flow_name="FlowA").__name__
        == "FlowA"
    )

    with pytest.raises(MetaflowException, match="No FlowSpec class named 'Missing'"):
        extract_flow_class_from_file(str(two_file), flow_name="Missing")

    inherited_file = tmp_path / "inherited_flow.py"
    inherited_file.write_text(format_flowfile(INHERITED_FLOW_CELL, flow=TrainFlow))
    assert (
        extract_flow_class_from_file(
            str(inherited_file), flow_name="TrainFlow"
        ).__name__
        == "TrainFlow"
    )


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
            finally:
                nb_runner.cleanup()

            nb_deployer = NBDeployer(flow_cls, base_dir=str(tmp_path))
            try:
                assert nb_deployer.deployer.flow_name == flow_cls.__name__
                with patch(
                    "metaflow.runner.click_api.MetaflowAPI.from_cli"
                ) as mock_cli:
                    deployer_impl = nb_deployer.deployer.argo_workflows()
                    assert mock_cli.call_args[1]["flow_name"] == flow_cls.__name__
                    assert deployer_impl.flow_file == nb_deployer.flow_file
            finally:
                nb_deployer.cleanup()


def test_nbrunner_and_nbdeployer_forward_flow_name(tmp_path):
    class FlowB(FlowSpec):
        @step
        def start(self):
            pass

    fake_ipython = _fake_ipython_module(TWO_FLOWS_CELL)
    with patch.dict(sys.modules, {"IPython": fake_ipython}):
        with patch("metaflow.runner.nbrun.Runner") as mock_runner:
            nb_runner = NBRunner(FlowB, base_dir=str(tmp_path))
            try:
                runner_kwargs = mock_runner.call_args[1]
                assert runner_kwargs["flow_name"] == "FlowB"
                with open(runner_kwargs["flow_file"]) as f:
                    content = f.read()
                assert content.endswith("if __name__ == '__main__':\n    FlowB()")
            finally:
                nb_runner.cleanup()

        with patch("metaflow.runner.nbdeploy.Deployer") as mock_deployer:
            nb_deployer = NBDeployer(FlowB, base_dir=str(tmp_path))
            try:
                deployer_kwargs = mock_deployer.call_args[1]
                assert deployer_kwargs["flow_name"] == "FlowB"
                with open(deployer_kwargs["flow_file"]) as f:
                    content = f.read()
                assert content.endswith("if __name__ == '__main__':\n    FlowB()")
            finally:
                nb_deployer.cleanup()


def test_statement_end_lineno_python37_fallback():
    import ast
    from metaflow.runner.utils import _statement_end_lineno

    cell_lines = TWO_FLOWS_CELL.splitlines()
    body = ast.parse(TWO_FLOWS_CELL).body

    class _NoEndLineno:
        def __init__(self, node):
            self.lineno = node.lineno

    targets = [stmt for stmt in body if isinstance(stmt, ast.ClassDef)]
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


def test_runner_and_deployer_reject_mismatched_flow_name(tmp_path):
    class FlowB(FlowSpec):
        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    two_file = tmp_path / "mismatched_flows.py"
    two_file.write_text(format_flowfile(TWO_FLOWS_CELL, flow=FlowB))

    with pytest.raises(MetaflowException, match="does not match entry point"):
        Runner(str(two_file), flow_name="FlowA", pylint=False)

    with pytest.raises(MetaflowException, match="does not match entry point"):
        Deployer(str(two_file), flow_name="FlowA")

    runner = Runner(str(two_file), flow_name="FlowB", pylint=False)
    assert runner.api()._flow_cls.__name__ == "FlowB"

    deployer = Deployer(str(two_file), flow_name="FlowB")
    assert deployer.flow_name == "FlowB"

    no_main_file = tmp_path / "no_main_flows.py"
    no_main_file.write_text(
        TWO_FLOWS_CELL.rsplit("\n", 2)[0] + "\n",
    )
    with pytest.raises(MetaflowException, match="does not match entry point"):
        Runner(str(no_main_file), flow_name="FlowB", pylint=False)

    helper_file = tmp_path / "helper_entry_flows.py"
    helper_file.write_text(
        TWO_FLOWS_CELL.rsplit("\n", 2)[0]
        + "\n\ndef main():\n    FlowB()\n\nif __name__ == '__main__':\n    main()\n"
    )
    helper_runner = Runner(str(helper_file), flow_name="FlowB", pylint=False)
    assert helper_runner.api()._flow_cls.__name__ == "FlowB"
    helper_deployer = Deployer(str(helper_file), flow_name="FlowB")
    assert helper_deployer.flow_name == "FlowB"
    with pytest.raises(MetaflowException, match="does not match entry point"):
        Runner(str(helper_file), flow_name="FlowA", pylint=False)

    factory_file = tmp_path / "factory_flows.py"
    factory_file.write_text(
        TWO_FLOWS_CELL.rsplit("\n", 2)[0]
        + "\n\ndef make_factory():\n    return lambda: FlowA()\n\n"
        + "if __name__ == '__main__':\n    make_factory()\n    FlowB()\n"
    )
    factory_runner = Runner(str(factory_file), flow_name="FlowB", pylint=False)
    assert factory_runner.api()._flow_cls.__name__ == "FlowB"
    assert Deployer(str(factory_file), flow_name="FlowB").flow_name == "FlowB"

    local_helper_file = tmp_path / "local_helper_flows.py"
    local_helper_file.write_text(
        TWO_FLOWS_CELL.rsplit("\n", 2)[0]
        + "\n\ndef main():\n    def unused():\n        FlowA()\n"
        + "    def launch():\n        FlowB()\n    launch()\n\n"
        + "if __name__ == '__main__':\n    main()\n"
    )
    local_runner = Runner(str(local_helper_file), flow_name="FlowB", pylint=False)
    assert local_runner.api()._flow_cls.__name__ == "FlowB"
    assert Deployer(str(local_helper_file), flow_name="FlowB").flow_name == "FlowB"

    lexical_file = tmp_path / "lexical_scope_flows.py"
    lexical_file.write_text(
        TWO_FLOWS_CELL.rsplit("\n", 2)[0]
        + "\n\ndef launch():\n    FlowB()\n\n"
        + "def run_flow():\n    launch()\n\n"
        + "def main():\n    def launch():\n        FlowA()\n    run_flow()\n\n"
        + "if __name__ == '__main__':\n    main()\n"
    )
    lexical_runner = Runner(str(lexical_file), flow_name="FlowB", pylint=False)
    assert lexical_runner.api()._flow_cls.__name__ == "FlowB"
    assert Deployer(str(lexical_file), flow_name="FlowB").flow_name == "FlowB"

    main_scope_file = tmp_path / "main_scope_helper_flows.py"
    main_scope_file.write_text(
        TWO_FLOWS_CELL.rsplit("\n", 2)[0]
        + "\n\ndef run_flow():\n    launch()\n\n"
        + "if __name__ == '__main__':\n"
        + "    def launch():\n        FlowB()\n"
        + "    run_flow()\n"
    )
    main_scope_runner = Runner(str(main_scope_file), flow_name="FlowB", pylint=False)
    assert main_scope_runner.api()._flow_cls.__name__ == "FlowB"
    assert Deployer(str(main_scope_file), flow_name="FlowB").flow_name == "FlowB"
