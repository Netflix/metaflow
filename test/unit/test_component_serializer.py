"""Regression tests for CardComponentCollector warning handling."""

import pytest

from metaflow.plugins.cards.component_serializer import (
    CardComponentCollector,
    ComponentStore,
)


@pytest.fixture
def collector_and_logger(mocker):
    logger = mocker.Mock()
    collector = CardComponentCollector(logger=logger, card_creator=mocker.Mock())
    return collector, logger


@pytest.mark.parametrize(
    "cards,expected_fragment",
    [
        (
            [("taskspec_card", None, False)],
            "Card of type `taskspec_card` is not an editable card.",
        ),
        (
            [("default", "card_a", True), ("default", "card_b", True)],
            "`current.card.components` cannot disambiguate between multiple @card decorators.",
        ),
    ],
    ids=["single-non-editable", "multiple-ambiguous-editable"],
)
def test_components_warns_once_and_returns_none_without_default_card(
    collector_and_logger, cards, expected_fragment
):
    collector, logger = collector_and_logger
    for card_type, card_id, editable in cards:
        collector._add_card(
            card_type=card_type,
            card_id=card_id,
            decorator_attributes={"type": card_type},
            card_options={},
            editable=editable,
        )
    collector._finalize()

    assert collector.components is None
    assert collector.components is None

    assert logger.call_count == 1
    msg = logger.call_args[0][0]
    assert "[@card WARNING]" in msg
    assert expected_fragment in msg
    assert logger.call_args[1] == {"timestamp": False, "bad": True}


def test_components_returns_store_for_single_editable_card(collector_and_logger):
    collector, logger = collector_and_logger
    collector._add_card(
        card_type="default",
        card_id=None,
        decorator_attributes={"type": "default"},
        card_options={},
        editable=True,
    )
    collector._finalize()

    assert isinstance(collector.components, ComponentStore)
    logger.assert_not_called()
