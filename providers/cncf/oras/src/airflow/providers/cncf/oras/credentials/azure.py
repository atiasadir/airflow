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

"""Azure Container Registry credentials from Microsoft Entra ID."""

from __future__ import annotations

import json
import math
import urllib.error
import urllib.parse
from functools import cached_property
from typing import TYPE_CHECKING, Any
from urllib.request import HTTPRedirectHandler, Request, build_opener

from airflow.providers.cncf.oras.credentials.base import RegistryCredentialProvider, RegistryCredentials
from airflow.providers.cncf.oras.exceptions import OrasTimeoutError
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

if TYPE_CHECKING:
    from azure.core.credentials import TokenCredential

ACR_SCOPE = "https://containerregistry.azure.net/.default"
DEFAULT_EXCHANGE_TIMEOUT = 30


class _RejectRedirects(HTTPRedirectHandler):
    """Fail on redirects so the Microsoft Entra token is only sent to the registry."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_OPENER = build_opener(_RejectRedirects)


class AzureContainerRegistryCredentialProvider(RegistryCredentialProvider):
    """
    Get Azure Container Registry credentials from Microsoft Entra ID without a stored secret.

    For every ORAS CLI command, the provider gets a Microsoft Entra access token and exchanges it at
    the registry's ``/oauth2/exchange`` endpoint for an ACR refresh token, which ORAS uses as an
    identity token. By default the access token comes from ``DefaultAzureCredential``, which uses
    Microsoft Entra Workload ID on AKS. The default requires the ``azure-identity`` package.

    :param client_id: Client ID of the managed identity or application to use. On AKS, Workload ID
        already sets ``AZURE_CLIENT_ID`` from the ServiceAccount annotation.
    :param scope: Microsoft Entra scope of the registry. Change it only for a sovereign cloud.
    :param timeout: Maximum seconds allowed for the token exchange.
    :param credential: Azure ``TokenCredential`` to use instead of ``DefaultAzureCredential``.
    """

    def __init__(
        self,
        *,
        client_id: str | None = None,
        scope: str = ACR_SCOPE,
        timeout: float = DEFAULT_EXCHANGE_TIMEOUT,
        credential: TokenCredential | None = None,
    ) -> None:
        if client_id is not None and (not isinstance(client_id, str) or not client_id):
            raise ValueError("client_id must be a non-empty string")
        if not isinstance(scope, str) or not scope:
            raise ValueError("scope must be a non-empty string")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise TypeError("timeout must be a number of seconds")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be finite and positive")
        self.client_id = client_id
        self.scope = scope
        self.timeout = timeout
        self._configured_credential = credential

    def __repr__(self) -> str:
        return (
            f"<AzureContainerRegistryCredentialProvider(client_id={self.client_id!r}, scope={self.scope!r})>"
        )

    def get_credentials(self, registry: str) -> RegistryCredentials:
        """Exchange a Microsoft Entra access token for an ACR refresh token for *registry*."""
        credential = self._credential
        try:
            access_token = credential.get_token(self.scope).token
        except Exception as error:
            raise PermissionError(f"Could not get a Microsoft Entra access token: {error}") from error
        return RegistryCredentials(password=self._exchange_access_token(registry, access_token))

    @cached_property
    def _credential(self) -> TokenCredential:
        if self._configured_credential is not None:
            return self._configured_credential
        try:
            from azure.identity import DefaultAzureCredential
        except ImportError as error:
            raise AirflowOptionalProviderFeatureException(
                "AzureContainerRegistryCredentialProvider requires azure-identity; "
                "install apache-airflow-providers-cncf-oras[azure]"
            ) from error
        if self.client_id is None:
            return DefaultAzureCredential()
        return DefaultAzureCredential(
            managed_identity_client_id=self.client_id,
            workload_identity_client_id=self.client_id,
        )

    def _exchange_access_token(self, registry: str, access_token: str) -> str:
        form = {"grant_type": "access_token", "service": registry, "access_token": access_token}
        request = Request(
            f"https://{registry}/oauth2/exchange",
            data=urllib.parse.urlencode(form).encode("ascii"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        try:
            with _OPENER.open(request, timeout=self.timeout) as response:
                payload = json.load(response)
        except urllib.error.HTTPError as error:
            raise PermissionError(
                f"Azure Container Registry {registry} rejected the Microsoft Entra token (HTTP {error.code})"
            ) from error
        except urllib.error.URLError as error:
            if isinstance(error.reason, TimeoutError):
                raise OrasTimeoutError(self._get_timeout_message(registry)) from error
            raise OSError(f"Could not reach Azure Container Registry {registry}") from error
        except TimeoutError as error:
            raise OrasTimeoutError(self._get_timeout_message(registry)) from error
        except ValueError as error:
            raise ValueError(
                f"Azure Container Registry {registry} returned an invalid token response"
            ) from error
        refresh_token = payload.get("refresh_token") if isinstance(payload, dict) else None
        if not isinstance(refresh_token, str) or not refresh_token:
            raise ValueError(f"Azure Container Registry {registry} returned no refresh token")
        return refresh_token

    def _get_timeout_message(self, registry: str) -> str:
        return f"Token exchange with Azure Container Registry {registry} timed out after {self.timeout}s"
