# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from __future__ import annotations

import io
import json
import sys
import urllib.error
from email.message import Message
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs
from urllib.request import Request

import pytest

from airflow.providers.cncf.oras.credentials import azure as azure_module
from airflow.providers.cncf.oras.credentials.azure import ACR_SCOPE, AzureContainerRegistryCredentialProvider
from airflow.providers.cncf.oras.credentials.base import RegistryCredentials
from airflow.providers.cncf.oras.exceptions import OrasTimeoutError
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

REGISTRY = "example.azurecr.io"
TOKEN_RESPONSE = json.dumps({"refresh_token": "registry-token"}).encode()


class FakeTokenCredential:
    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.scopes: list[tuple[str, ...]] = []

    def get_token(self, *scopes: str, **_: Any) -> SimpleNamespace:
        self.scopes.append(scopes)
        return SimpleNamespace(token="entra-token", expires_on=0)


class FakeOpener:
    def __init__(self, response: bytes | BaseException) -> None:
        self.response = response
        self.requests: list[tuple[Request, float]] = []

    def open(self, request: Request, timeout: float) -> io.BytesIO:
        self.requests.append((request, timeout))
        if isinstance(self.response, BaseException):
            raise self.response
        return io.BytesIO(self.response)


def use_opener(monkeypatch: pytest.MonkeyPatch, response: bytes | BaseException) -> FakeOpener:
    opener = FakeOpener(response)
    monkeypatch.setattr(azure_module, "_OPENER", opener)
    return opener


def build_provider() -> AzureContainerRegistryCredentialProvider:
    credential: Any = FakeTokenCredential()
    return AzureContainerRegistryCredentialProvider(credential=credential)


def test_exchanges_entra_token_for_registry_refresh_token(monkeypatch: pytest.MonkeyPatch) -> None:
    opener = use_opener(monkeypatch, TOKEN_RESPONSE)
    credential: Any = FakeTokenCredential()
    provider = AzureContainerRegistryCredentialProvider(credential=credential, timeout=12)

    assert provider.get_credentials(REGISTRY) == RegistryCredentials(password="registry-token")

    assert credential.scopes == [(ACR_SCOPE,)]
    request, timeout = opener.requests[0]
    assert request.full_url == f"https://{REGISTRY}/oauth2/exchange"
    assert request.get_method() == "POST"
    assert isinstance(request.data, bytes)
    assert parse_qs(request.data.decode()) == {
        "grant_type": ["access_token"],
        "service": [REGISTRY],
        "access_token": ["entra-token"],
    }
    assert timeout == 12


def test_rejected_exchange_reports_only_the_status(monkeypatch: pytest.MonkeyPatch) -> None:
    use_opener(
        monkeypatch,
        urllib.error.HTTPError(
            f"https://{REGISTRY}/oauth2/exchange", 401, "denied entra-token", Message(), None
        ),
    )

    with pytest.raises(PermissionError, match=r"HTTP 401") as raised:
        build_provider().get_credentials(REGISTRY)

    assert "entra-token" not in str(raised.value)


def test_redirects_are_rejected() -> None:
    handler = azure_module._RejectRedirects()

    assert (
        handler.redirect_request(Request(f"https://{REGISTRY}"), None, 307, "", Message(), "https://x")
        is None
    )
    assert any(isinstance(item, azure_module._RejectRedirects) for item in azure_module._OPENER.handlers)


@pytest.mark.parametrize(
    ("error", "expected", "match"),
    [
        (urllib.error.URLError(TimeoutError()), OrasTimeoutError, "timed out after 30s"),
        (TimeoutError(), OrasTimeoutError, "timed out after 30s"),
        (urllib.error.URLError("unreachable"), OSError, "Could not reach"),
    ],
)
def test_network_errors(
    monkeypatch: pytest.MonkeyPatch, error: BaseException, expected: type[Exception], match: str
) -> None:
    use_opener(monkeypatch, error)

    with pytest.raises(expected, match=match):
        build_provider().get_credentials(REGISTRY)


@pytest.mark.parametrize(
    "body", [b"not json", b"[]", b"{}", b'{"refresh_token": ""}', b'{"refresh_token": 1}']
)
def test_invalid_exchange_response(monkeypatch: pytest.MonkeyPatch, body: bytes) -> None:
    use_opener(monkeypatch, body)

    with pytest.raises(ValueError, match="invalid token response|no refresh token"):
        build_provider().get_credentials(REGISTRY)


def test_token_failure_is_a_permission_error() -> None:
    class FailingCredential:
        def get_token(self, *scopes: str, **kwargs: Any) -> None:
            raise RuntimeError("no federated token")

    credential: Any = FailingCredential()

    with pytest.raises(PermissionError, match="Could not get a Microsoft Entra access token"):
        AzureContainerRegistryCredentialProvider(credential=credential).get_credentials(REGISTRY)


@pytest.mark.parametrize(
    ("client_id", "expected_kwargs"),
    [
        (None, {}),
        (
            "client-id",
            {"managed_identity_client_id": "client-id", "workload_identity_client_id": "client-id"},
        ),
    ],
)
def test_default_azure_credential_is_created_once(
    monkeypatch: pytest.MonkeyPatch, client_id: str | None, expected_kwargs: dict[str, str]
) -> None:
    created: list[FakeTokenCredential] = []

    def default_azure_credential(**kwargs: Any) -> FakeTokenCredential:
        created.append(FakeTokenCredential(**kwargs))
        return created[-1]

    fake_module: Any = SimpleNamespace(DefaultAzureCredential=default_azure_credential)
    monkeypatch.setitem(sys.modules, "azure.identity", fake_module)
    use_opener(monkeypatch, TOKEN_RESPONSE)
    provider = AzureContainerRegistryCredentialProvider(client_id=client_id)

    provider.get_credentials(REGISTRY)
    provider.get_credentials(REGISTRY)

    assert [credential.kwargs for credential in created] == [expected_kwargs]
    assert created[0].scopes == [(ACR_SCOPE,), (ACR_SCOPE,)]


def test_missing_azure_identity_has_actionable_error(monkeypatch: pytest.MonkeyPatch) -> None:
    missing: Any = None
    monkeypatch.setitem(sys.modules, "azure.identity", missing)

    with pytest.raises(
        AirflowOptionalProviderFeatureException, match=r"apache-airflow-providers-cncf-oras\[azure\]"
    ):
        AzureContainerRegistryCredentialProvider().get_credentials(REGISTRY)


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"client_id": ""}, ValueError),
        ({"scope": ""}, ValueError),
        ({"timeout": True}, TypeError),
        ({"timeout": "30"}, TypeError),
        ({"timeout": 0}, ValueError),
        ({"timeout": float("inf")}, ValueError),
    ],
)
def test_rejects_invalid_arguments(kwargs: dict[str, Any], error: type[Exception]) -> None:
    with pytest.raises(error):
        AzureContainerRegistryCredentialProvider(**kwargs)
