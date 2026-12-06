import os
import time

import pytest

from metaflow.decorators import StepDecorator, extract_step_decorator_from_decospec
from metaflow.exception import MetaflowException
import metaflow.metaflow_config
from metaflow.plugins.secrets.secrets_decorator import (
    SecretsDecorator,
    SecretSpec,
    validate_env_vars_across_secrets,
    validate_env_vars_vs_existing_env,
    validate_env_vars,
    get_secrets_backend_provider,
)


@pytest.fixture
def default_secrets_backend(mocker):
    mocker.patch(
        "metaflow.metaflow_config.DEFAULT_SECRETS_BACKEND_TYPE",
        "some-default-backend-type",
    )


def test_missing_default_secrets_backend_type(mocker):
    mocker.patch("metaflow.metaflow_config.DEFAULT_SECRETS_BACKEND_TYPE", None)
    assert metaflow.metaflow_config.DEFAULT_SECRETS_BACKEND_TYPE is None
    with pytest.raises(MetaflowException):
        SecretSpec.secret_spec_from_str("secret_id", None)


def test_secret_spec_from_str_explicit_type(default_secrets_backend):
    assert SecretSpec.secret_spec_from_str("explicit-type.the_id", None).to_json() == {
        "options": {},
        "secret_id": "the_id",
        "secrets_backend_type": "explicit-type",
        "role": None,
    }


def test_secret_spec_from_str_implicit_type(default_secrets_backend):
    assert SecretSpec.secret_spec_from_str("the_id", None).to_json() == {
        "options": {},
        "secret_id": "the_id",
        "secrets_backend_type": "some-default-backend-type",
        "role": None,
    }


def test_secret_spec_from_dict_explicit_type_no_options(default_secrets_backend):
    assert SecretSpec.secret_spec_from_dict(
        {"type": "explicit-type", "id": "the_id"}, None
    ).to_json() == {
        "options": {},
        "secret_id": "the_id",
        "secrets_backend_type": "explicit-type",
        "role": None,
    }


def test_secret_spec_from_dict_implicit_type_with_options(default_secrets_backend):
    assert SecretSpec.secret_spec_from_dict(
        {"id": "the_id", "options": {"a": "b"}}, None
    ).to_json() == {
        "options": {"a": "b"},
        "secret_id": "the_id",
        "secrets_backend_type": "some-default-backend-type",
        "role": None,
    }


def test_role_resolution_source_level_wins(default_secrets_backend):
    assert SecretSpec.secret_spec_from_dict(
        {"id": "the_id", "role": "source-level-role"},
        "decorator-level-role",
    ).to_json() == {
        "secret_id": "the_id",
        "secrets_backend_type": "some-default-backend-type",
        "role": "source-level-role",
        "options": {},
    }


def test_role_resolution_falls_back_to_decorator_level(default_secrets_backend):
    assert SecretSpec.secret_spec_from_dict(
        {"id": "the_id"},
        role="decorator-level-role",
    ).to_json() == {
        "secret_id": "the_id",
        "secrets_backend_type": "some-default-backend-type",
        "role": "decorator-level-role",
        "options": {},
    }


@pytest.mark.parametrize(
    "spec_dict",
    [
        {"type": 42, "id": "the_id"},
        {"id": 42},
        {"id": "the_id", "options": []},
        {"id": "the_id", "role": 42},
    ],
    ids=["bad_type", "bad_id", "bad_options", "bad_role"],
)
def test_secret_spec_from_dict_rejects_invalid(spec_dict, default_secrets_backend):
    with pytest.raises(MetaflowException):
        SecretSpec.secret_spec_from_dict(spec_dict, None)


def test_secrets_provider_resolution_unknown_backend():
    with pytest.raises(MetaflowException):
        get_secrets_backend_provider(str(time.time()))


def test_validate_env_vars_across_secrets_rejects_overlap():
    all_secrets_env_vars = [
        (SecretSpec.secret_spec_from_str("t.1", None), {"A": "a", "B": "b"}),
        (SecretSpec.secret_spec_from_str("t.2", None), {"B": "b", "C": "c"}),
    ]
    with pytest.raises(MetaflowException):
        validate_env_vars_across_secrets(all_secrets_env_vars)


def test_validate_env_vars_vs_existing_env_rejects_collision():
    existing_os_env_k, existing_os_env_v = next(iter(os.environ.items()))
    all_secrets_env_vars = [
        (
            SecretSpec.secret_spec_from_str("t.1", None),
            {"A": "a", existing_os_env_k: existing_os_env_v},
        ),
    ]
    with pytest.raises(MetaflowException):
        validate_env_vars_vs_existing_env(all_secrets_env_vars)


def test_validate_env_vars_accepts_typical_keys():
    validate_env_vars(
        {
            "TYPICAL_KEY_1": "TYPICAL_VALUE_1",
            "_typical_key_2": "typical_value_2",
        }
    )


@pytest.mark.parametrize("bad_key", [1, tuple(), b"old_school"])
def test_validate_env_vars_rejects_mistyped_keys(bad_key):
    with pytest.raises(MetaflowException):
        validate_env_vars({bad_key: "v"})


@pytest.mark.parametrize("bad_value", [1, {}, b"old_school"])
def test_validate_env_vars_rejects_mistyped_values(bad_value):
    with pytest.raises(MetaflowException):
        validate_env_vars({"K": bad_value})


@pytest.mark.parametrize(
    "weird_key",
    [
        "1_",
        "hello world",
        "hey_arnold!",
        "I_♥_NY",
        "door-",
        "METAFLOW_SOMETHING_OR_OTHER",
    ],
)
def test_validate_env_vars_rejects_weird_keys(weird_key):
    with pytest.raises(MetaflowException):
        validate_env_vars({weird_key: "v"})


@pytest.mark.parametrize(
    "attr_val",
    [
        False,
        True,
        0,
        1,
        1.5,
        "role-a",
        "False",
        "True",
        "false",
        "true",
        "null",
        "123",
        "1.5",
        "[1]",
        '{"a": 1}',
    ],
    ids=[
        "bool-false",
        "bool-true",
        "zero",
        "one",
        "float",
        "str",
        "str-False",
        "str-True",
        "str-false",
        "str-true",
        "str-null",
        "str-int",
        "str-float",
        "str-list",
        "str-dict",
    ],
)
def test_decorator_spec_roundtrips_booleans_and_scalars(attr_val):
    class _TestDeco(StepDecorator):
        name = "_test_bool_deco"
        defaults = {"val": None}

    spec = _TestDeco(attributes={"val": attr_val}).make_decorator_spec()
    _, kwargs = _TestDeco.extract_args_kwargs_from_decorator_spec(spec.split(":", 1)[1])
    assert kwargs["val"] == attr_val
    assert type(kwargs["val"]) is type(attr_val)


@pytest.mark.parametrize(
    "raw_val, expected",
    [("false", False), ("False", False), ("true", True), ("True", True)],
)
def test_extract_decorator_spec_parses_bool_literals(raw_val, expected):
    deco, has_args = extract_step_decorator_from_decospec(
        f"secrets:allow_override={raw_val}"
    )
    assert has_args is True
    assert deco.attributes["allow_override"] is expected


def test_quoted_bool_string_preserved_for_bool_default_attribute():
    deco, _ = extract_step_decorator_from_decospec('secrets:allow_override="False"')
    assert deco.attributes["allow_override"] == "False"
    assert type(deco.attributes["allow_override"]) is str

    serialized = deco.make_decorator_spec()
    assert 'allow_override=\\"False\\"' in serialized

    worker_deco, _ = extract_step_decorator_from_decospec(serialized)
    assert worker_deco.attributes["allow_override"] == "False"
    assert type(worker_deco.attributes["allow_override"]) is str


@pytest.mark.parametrize(
    "spec, expected_id",
    [
        ("card:id=False", "False"),
        ("card:id=True", "True"),
        ('card:id="False"', "False"),
        ('card:id="True"', "True"),
        ('card:id="false"', "false"),
        ('card:id="true"', "true"),
        ('card:id="123"', "123"),
    ],
)
def test_card_id_string_preserved_across_spec_roundtrip_and_task_pre_step(
    mocker, monkeypatch, spec, expected_id
):
    from metaflow.plugins.cards.card_decorator import CardDecorator

    deco, _ = extract_step_decorator_from_decospec(spec)
    assert deco.attributes["id"] == expected_id
    assert type(deco.attributes["id"]) is str

    serialized = deco.make_decorator_spec()
    assert f'id=\\"{expected_id}\\"' in serialized

    worker_deco, _ = extract_step_decorator_from_decospec(serialized)
    assert worker_deco.attributes["id"] == expected_id
    assert type(worker_deco.attributes["id"]) is str

    monkeypatch.setattr(CardDecorator, "_GLOBAL_CARD_INFO", {})
    monkeypatch.setattr(CardDecorator, "total_decos_on_step", {})
    monkeypatch.setattr(CardDecorator, "_called_once", {})
    monkeypatch.setattr(CardDecorator, "step_counter", 0)
    monkeypatch.setattr(CardDecorator, "card_creator", None)
    monkeypatch.setattr(CardDecorator, "task_finished_decos", 0)
    monkeypatch.setattr(CardDecorator, "_config_values", None)
    monkeypatch.setattr(CardDecorator, "_config_file_name", None)

    fake_collector = mocker.Mock()
    fake_collector._add_card.return_value = {"uuid": "card-uuid-1"}
    fake_current = mocker.Mock(card=fake_collector)
    monkeypatch.setattr("metaflow.plugins.cards.card_decorator.current", fake_current)
    monkeypatch.setattr(
        "metaflow.plugins.cards.card_decorator.CardCreator", mocker.Mock()
    )
    monkeypatch.setattr(
        "metaflow.plugins.cards.card_decorator.CardComponentCollector",
        lambda *a, **kw: fake_collector,
    )

    flow = mocker.Mock()
    flow._get_parameters.return_value = []
    env = mocker.Mock(TYPE="local")
    datastore = mocker.Mock(TYPE="local", datastore_root="/tmp")
    metadata = mocker.Mock(TYPE="local")
    logger = mocker.Mock()

    worker_deco.step_init(flow, None, "start", [worker_deco], env, datastore, logger)
    worker_deco.task_pre_step(
        "start", None, metadata, "1", "1", flow, None, 0, 0, None, None
    )

    assert worker_deco._user_set_card_id == expected_id
    logger.assert_not_called()


@pytest.mark.parametrize("allow_override", [False, True], ids=["false", "true"])
def test_secrets_decorator_allow_override_roundtrip_on_worker(
    mocker, monkeypatch, default_secrets_backend, allow_override
):
    monkeypatch.setenv("EXISTING_KEY", "original")
    provider = mocker.Mock()
    provider.get_secret_as_dict.return_value = {"EXISTING_KEY": "secret-val"}
    mocker.patch(
        "metaflow.plugins.secrets.secrets_decorator.get_secrets_backend_provider",
        return_value=provider,
    )

    spec = SecretsDecorator(
        attributes={"sources": ["t.1"], "allow_override": allow_override}
    ).make_decorator_spec()
    assert f"allow_override={str(allow_override).lower()}" in spec

    worker_deco, _ = extract_step_decorator_from_decospec(spec)
    assert worker_deco.attributes["allow_override"] is allow_override

    args = ("start", None, None, "1", "1", None, None, 0, 0, None, None)
    if allow_override:
        worker_deco.task_pre_step(*args)
        assert os.environ["EXISTING_KEY"] == "secret-val"
    else:
        with pytest.raises(MetaflowException):
            worker_deco.task_pre_step(*args)
        assert os.environ["EXISTING_KEY"] == "original"


@pytest.mark.parametrize("bad_val", ["False", "yes", 1])
def test_secrets_decorator_rejects_non_bool_allow_override(
    mocker, monkeypatch, default_secrets_backend, bad_val
):
    monkeypatch.setenv("EXISTING_KEY", "original")
    provider = mocker.Mock()
    provider.get_secret_as_dict.return_value = {"EXISTING_KEY": "secret-val"}
    mocker.patch(
        "metaflow.plugins.secrets.secrets_decorator.get_secrets_backend_provider",
        return_value=provider,
    )

    deco = SecretsDecorator(attributes={"sources": ["t.1"], "allow_override": bad_val})
    with pytest.raises(MetaflowException, match="must be a boolean"):
        deco.task_pre_step("start", None, None, "1", "1", None, None, 0, 0, None, None)
    assert os.environ["EXISTING_KEY"] == "original"
