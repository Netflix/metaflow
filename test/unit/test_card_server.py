"""Unit tests for `metaflow.plugins.cards.card_server` (`cards_for_run`)."""

from io import BytesIO
import json
from types import SimpleNamespace

import pytest

from metaflow.plugins.cards.card_server import CardViewerRoutes, cards_for_run


class _FakeCard:
    def __init__(self, card_hash, card_type="default", path="card.html", card_id=None):
        self.hash = card_hash
        self.type = card_type
        self.path = path
        self.id = card_id


class _FakeTask:
    def __init__(
        self, step_name, task_id, finished=False, flow_name="TestFlow", run_id="1"
    ):
        self.id = task_id
        self.pathspec = f"{flow_name}/{run_id}/{step_name}/{task_id}"
        self.finished = finished


class _FakeStep:
    def __init__(self, name, tasks):
        self.name = name
        self._tasks = list(tasks)
        self._by_id = {task.id: task for task in self._tasks}

    def tasks(self):
        return iter(self._tasks)

    def __getitem__(self, task_id):
        return self._by_id[task_id]


class _FakeRun:
    def __init__(self, steps, flow_name="TestFlow", run_id="1"):
        self.parent = SimpleNamespace(id=flow_name)
        self.id = run_id
        self._steps = list(steps)
        self._by_name = {step.name: step for step in self._steps}

    def steps(self):
        return iter(self._steps)

    def __getitem__(self, step_name):
        return self._by_name[step_name]


def _build_run(card_counts_per_task, finished_flags=None):
    """Build a fake run with one task per entry in `card_counts_per_task`."""
    tasks = []
    cards_by_pathspec = {}
    for idx, count in enumerate(card_counts_per_task):
        finished = finished_flags[idx] if finished_flags else False
        task = _FakeTask("start", str(idx + 1), finished=finished)
        tasks.append(task)
        cards_by_pathspec[task.pathspec] = [
            _FakeCard(f"hash-{idx}-{c_idx}") for c_idx in range(count)
        ]
    return _FakeRun([_FakeStep("start", tasks)]), cards_by_pathspec


@pytest.mark.parametrize(
    "card_counts, max_cards, expected_count, expected_task_calls",
    [
        ([2], 1, 1, 1),
        ([1, 1], 1, 1, 1),
        ([2, 2], 2, 2, 1),
        ([2, 2], 3, 3, 2),
        ([2, 1], 5, 3, 2),
    ],
    ids=[
        "single-task-two-cards-limit-one",
        "two-tasks-stops-before-second-task",
        "two-tasks-limit-two-from-first",
        "two-tasks-limit-three",
        "fewer-cards-than-limit",
    ],
)
def test_cards_for_run_stops_cleanly_at_max_cards(
    mocker, card_counts, max_cards, expected_count, expected_task_calls
):
    run, cards_by_pathspec = _build_run(card_counts)
    mock_cards_for_task = mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        side_effect=lambda ds, pathspec, **kwargs: iter(cards_by_pathspec[pathspec]),
    )

    result = list(
        cards_for_run(
            flow_datastore=object(),
            run_object=run,
            only_running=False,
            max_cards=max_cards,
        )
    )

    assert len(result) == expected_count
    assert mock_cards_for_task.call_count == expected_task_calls
    expected_pairs = [
        (pathspec, card)
        for pathspec, cards in cards_by_pathspec.items()
        for card in cards
    ][:expected_count]
    assert result == expected_pairs


@pytest.mark.parametrize(
    "max_cards, expected_count, expected_task_calls",
    [
        (0, 0, 0),
        (-1, 0, 0),
        (None, 3, 2),
    ],
    ids=["zero", "negative", "unlimited"],
)
def test_cards_for_run_handles_non_positive_and_unlimited_max_cards(
    mocker, max_cards, expected_count, expected_task_calls
):
    run, cards_by_pathspec = _build_run([2, 1])
    mock_cards_for_task = mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        side_effect=lambda ds, pathspec, **kwargs: iter(cards_by_pathspec[pathspec]),
    )

    result = list(
        cards_for_run(
            flow_datastore=object(),
            run_object=run,
            only_running=False,
            max_cards=max_cards,
        )
    )

    assert len(result) == expected_count
    assert mock_cards_for_task.call_count == expected_task_calls


def test_cards_for_run_skips_finished_tasks_when_only_running(mocker):
    run, cards_by_pathspec = _build_run([2, 2], finished_flags=[True, False])
    mock_cards_for_task = mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        side_effect=lambda ds, pathspec, **kwargs: iter(cards_by_pathspec[pathspec]),
    )

    result = list(
        cards_for_run(
            flow_datastore=object(),
            run_object=run,
            only_running=True,
            max_cards=1,
        )
    )

    assert len(result) == 1
    assert result[0][0] == "TestFlow/1/start/2"
    mock_cards_for_task.assert_called_once()


def test_cards_for_run_skips_none_generator_and_none_run(mocker):
    assert (
        list(
            cards_for_run(
                flow_datastore=object(),
                run_object=None,
                only_running=False,
                max_cards=5,
            )
        )
        == []
    )

    run, cards_by_pathspec = _build_run([1, 2])
    mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        side_effect=lambda ds, pathspec, **kwargs: (
            None if pathspec.endswith("/1") else iter(cards_by_pathspec[pathspec])
        ),
    )

    result = list(
        cards_for_run(
            flow_datastore=object(),
            run_object=run,
            only_running=False,
            max_cards=5,
        )
    )

    assert [pathspec for pathspec, _ in result] == [
        "TestFlow/1/start/2",
        "TestFlow/1/start/2",
    ]


def test_cards_for_run_forwards_filter_arguments(mocker):
    run, cards_by_pathspec = _build_run([1])
    flow_ds = object()
    mock_cards_for_task = mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        side_effect=lambda ds, pathspec, **kwargs: iter(cards_by_pathspec[pathspec]),
    )

    list(
        cards_for_run(
            flow_datastore=flow_ds,
            run_object=run,
            only_running=False,
            card_type="blank",
            card_hash="abc",
            card_id="main",
            max_cards=1,
        )
    )

    mock_cards_for_task.assert_called_once_with(
        flow_ds,
        "TestFlow/1/start/1",
        card_type="blank",
        card_hash="abc",
        card_id="main",
    )


def test_get_runinfo_returns_json_when_cards_reach_max_cards(mocker):
    run, cards_by_pathspec = _build_run([3])
    mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        side_effect=lambda ds, pathspec, **kwargs: iter(cards_by_pathspec[pathspec]),
    )

    handler = CardViewerRoutes.__new__(CardViewerRoutes)
    handler.wfile = BytesIO()
    handler.send_response = mocker.Mock()
    handler.send_header = mocker.Mock()
    handler.end_headers = mocker.Mock()
    handler.card_options = SimpleNamespace(
        refresh_run=lambda: False,
        run_object=run,
        flow_datastore=object(),
        only_running=False,
        max_cards=2,
        poll_interval=5,
        flow_name="TestFlow",
    )

    handler.get_runinfo(None)

    handler.send_response.assert_called_once_with(200)
    payload = json.loads(handler.wfile.getvalue().decode("utf-8"))
    assert payload["status"] == "ok"
    assert payload["flow"] == "TestFlow"
    assert payload["run_id"] == "1"
    assert len(payload["cards"]) == 2
    assert [c["card_object"]["hash"] for c in payload["cards"]] == [
        "hash-0-0",
        "hash-0-1",
    ]
