import sys
import types
from unittest.mock import MagicMock

import pytest

from metaflow.plugins.azure import azure_utils
from metaflow.plugins.azure.azure_exceptions import MetaflowAzureAuthenticationError


def _stub_azure_modules(monkeypatch):
    class ClientAuthenticationError(Exception):
        pass

    class ResourceNotFoundError(Exception):
        pass

    class ResourceExistsError(Exception):
        pass

    class AzureError(Exception):
        pass

    class TokenCredential:
        pass

    azure_mod = types.ModuleType("azure")
    core_mod = types.ModuleType("azure.core")
    exc_mod = types.ModuleType("azure.core.exceptions")
    exc_mod.ClientAuthenticationError = ClientAuthenticationError
    exc_mod.ResourceNotFoundError = ResourceNotFoundError
    exc_mod.ResourceExistsError = ResourceExistsError
    exc_mod.AzureError = AzureError
    cred_mod = types.ModuleType("azure.core.credentials")
    cred_mod.TokenCredential = TokenCredential
    storage_mod = types.ModuleType("azure.storage")
    blob_mod = types.ModuleType("azure.storage.blob")
    identity_mod = types.ModuleType("azure.identity")

    for name, mod in [
        ("azure", azure_mod),
        ("azure.core", core_mod),
        ("azure.core.exceptions", exc_mod),
        ("azure.core.credentials", cred_mod),
        ("azure.storage", storage_mod),
        ("azure.storage.blob", blob_mod),
        ("azure.identity", identity_mod),
    ]:
        monkeypatch.setitem(sys.modules, name, mod)

    return ClientAuthenticationError


def test_static_token_credential_caches_fallback_credential(monkeypatch):
    _stub_azure_modules(monkeypatch)
    monkeypatch.setattr(azure_utils.time, "time", lambda: 1000.0)

    fallback_token = types.SimpleNamespace(token="fresh", expires_on=5000.0)
    fallback_cred = MagicMock()
    fallback_cred.get_token.return_value = fallback_token
    create_cred = MagicMock(return_value=fallback_cred)
    monkeypatch.setattr(azure_utils, "create_cacheable_azure_credential", create_cred)

    expiring_token = types.SimpleNamespace(token="old", expires_on=1100.0)
    cred = azure_utils.create_static_token_credential(expiring_token)

    assert cred.get_token("scope") is fallback_token
    assert cred.get_token("scope") is fallback_token
    create_cred.assert_called_once_with()
    assert fallback_cred.get_token.call_count == 2


def test_static_token_credential_resets_fallback_on_error(monkeypatch):
    _stub_azure_modules(monkeypatch)
    monkeypatch.setattr(azure_utils.time, "time", lambda: 1000.0)

    bad_cred = MagicMock()
    bad_cred.get_token.side_effect = RuntimeError("provider expired")
    good_token = types.SimpleNamespace(token="recovered", expires_on=5000.0)
    good_cred = MagicMock()
    good_cred.get_token.return_value = good_token
    create_cred = MagicMock(side_effect=[bad_cred, good_cred])
    monkeypatch.setattr(azure_utils, "create_cacheable_azure_credential", create_cred)

    expiring_token = types.SimpleNamespace(token="old", expires_on=1100.0)
    cred = azure_utils.create_static_token_credential(expiring_token)

    with pytest.raises(RuntimeError, match="provider expired"):
        cred.get_token("scope")
    assert cred.get_token("scope") is good_token
    assert create_cred.call_count == 2


def test_process_exception_handles_empty_client_auth_error(monkeypatch):
    client_auth_error = _stub_azure_modules(monkeypatch)

    with pytest.raises(MetaflowAzureAuthenticationError) as exc_info:
        azure_utils.process_exception(client_auth_error(""))
    assert exc_info.value.message == ""

    with pytest.raises(MetaflowAzureAuthenticationError) as exc_info:
        azure_utils.process_exception(client_auth_error("line 1\nfinal reason"))
    assert exc_info.value.message == "final reason"
