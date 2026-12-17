import base64
import sys

from metaflow.plugins.gcp.gcp_secret_manager_secrets_provider import (
    GcpSecretManagerSecretsProvider,
)
from metaflow.plugins.secrets.utils import validate_env_vars

# Not valid UTF-8, like a keystore or certificate file.
BINARY_PAYLOAD = b"\xff\xfe\x00binary"


def test_binary_secret_returns_base64_str(mocker):
    """Regression test for #3521: options={"binary": True} must not UTF-8 decode the
    payload and must return a str, or @secrets rejects it in validate_env_vars."""
    # Fake only the GCP client (google-cloud-secret-manager is not a test dependency).
    service = mocker.MagicMock()
    client = service.SecretManagerServiceClient.return_value
    client.access_secret_version.return_value.payload.data = BINARY_PAYLOAD
    mocker.patch.dict(
        sys.modules,
        {
            "google.cloud.secretmanager_v1.services.secret_manager_service": service,
            "google.cloud.secretmanager_v1.services.secret_manager_service.transports": mocker.MagicMock(),
        },
    )
    mocker.patch(
        "metaflow.plugins.gcp.gcp_secret_manager_secrets_provider.get_credentials",
        return_value=(None, None),
    )

    result = GcpSecretManagerSecretsProvider().get_secret_as_dict(
        "projects/123/secrets/my-secret", options={"binary": True}
    )

    assert result == {"my_secret": base64.b64encode(BINARY_PAYLOAD).decode()}
    # Same check the @secrets decorator runs on every provider's result.
    validate_env_vars(result)
