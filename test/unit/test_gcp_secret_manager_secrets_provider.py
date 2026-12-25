import base64
import sys
import types

import pytest

from metaflow.exception import MetaflowException
from metaflow.plugins.secrets.utils import validate_env_vars

SECRET_ID = "projects/123/secrets/db-password/versions/1"


@pytest.fixture
def provider(monkeypatch):
    """Provider wired to a fake Secret Manager client (no GCP access needed)."""
    import metaflow.plugins.gcp.gcp_secret_manager_secrets_provider as mod

    state = {"data": b""}

    class FakeClient:
        def __init__(self, credentials=None):
            pass

        def access_secret_version(self, request):
            return types.SimpleNamespace(
                payload=types.SimpleNamespace(data=state["data"])
            )

    class FakeTransport:
        AUTH_SCOPES = ()

    pkg = "google.cloud.secretmanager_v1.services.secret_manager_service"
    for name in [
        "google",
        "google.cloud",
        "google.cloud.secretmanager_v1",
        "google.cloud.secretmanager_v1.services",
        pkg,
        pkg + ".transports",
    ]:
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    sys.modules[pkg].SecretManagerServiceClient = FakeClient
    sys.modules[pkg + ".transports"].SecretManagerServiceTransport = FakeTransport
    monkeypatch.setattr(mod, "get_credentials", lambda scopes=None: (None, None))

    p = mod.GcpSecretManagerSecretsProvider()
    p.set_payload = lambda data: state.__setitem__("data", data)
    return p


def test_binary_returns_base64_str(provider):
    provider.set_payload(b"fake-secret")
    result = provider.get_secret_as_dict(SECRET_ID, options={"binary": True})
    assert result == {"db-password".replace("-", "_"): "ZmFrZS1zZWNyZXQ="}
    assert all(isinstance(v, str) for v in result.values())
    validate_env_vars(result)  # must not raise


def test_binary_accepts_non_utf8_payload(provider):
    payload = b"\xff\xfe\x00\x81"
    provider.set_payload(payload)
    result = provider.get_secret_as_dict(SECRET_ID, options={"binary": True})
    assert base64.b64decode(result["db_password"]) == payload


def test_binary_with_env_var_name(provider):
    provider.set_payload(b"\xff\xfe")
    result = provider.get_secret_as_dict(
        SECRET_ID, options={"binary": True, "env_var_name": "MY_SECRET"}
    )
    assert list(result) == ["MY_SECRET"]


def test_env_var_name_without_binary(provider):
    provider.set_payload(b"hunter2")
    result = provider.get_secret_as_dict(SECRET_ID, options={"env_var_name": "PW"})
    assert result == {"PW": "hunter2"}


def test_plain_and_json_still_work(provider):
    provider.set_payload(b"hunter2")
    assert provider.get_secret_as_dict(SECRET_ID) == {"db_password": "hunter2"}
    provider.set_payload(b'{"a-b": 1, "c": "d"}')
    assert provider.get_secret_as_dict(SECRET_ID, options={"json": True}) == {
        "a_b": "1",
        "c": "d",
    }


def test_validate_env_vars_does_not_leak_value():
    with pytest.raises(MetaflowException) as ei:
        validate_env_vars({"DB_PASSWORD": b"ZmFrZS1zZWNyZXQ="})
    msg = str(ei.value)
    assert "DB_PASSWORD" in msg
    assert "ZmFrZS1zZWNyZXQ=" not in msg
