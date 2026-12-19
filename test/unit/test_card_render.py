import pytest

from metaflow.plugins.cards.card_modules.card import MetaflowCard
from metaflow.plugins.cards.card_cli import update_card


class MissingRenderCard(MetaflowCard):
    type = "missing_render"


class ImplementedRenderCard(MetaflowCard):
    type = "implemented_render"

    def render(self, task):
        return "<html>rendered</html>"


def test_metaflow_card_render_raises_not_implemented():
    card = MissingRenderCard()

    with pytest.raises(NotImplementedError):
        card.render(task=None)


def test_update_card_render_names_card_without_render():
    card = MissingRenderCard()

    with pytest.raises(
        NotImplementedError,
        match="Card of type missing_render does not implement `render`",
    ):
        update_card(card, "render", task=None, data=None)


def test_update_card_render_still_supports_implemented_cards():
    card = ImplementedRenderCard()

    rendered = update_card(card, "render", task=None, data={})

    assert rendered.is_implemented is True
    assert rendered.data == "<html>rendered</html>"
