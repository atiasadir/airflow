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

from typing import Any

import pytest

from airflow.providers.cncf.oras.credentials.azure import AzureContainerRegistryCredentialProvider
from airflow.providers.cncf.oras.credentials.base import (
    RegistryCredentialProvider,
    RegistryCredentials,
    build_credential_provider,
)

AZURE_CLASSPATH = f"{AzureContainerRegistryCredentialProvider.__module__}.{AzureContainerRegistryCredentialProvider.__name__}"


class StaticProvider(RegistryCredentialProvider):
    def __init__(self, token: str = "token") -> None:
        self.token = token

    def get_credentials(self, registry: str) -> RegistryCredentials:
        return RegistryCredentials(password=f"{self.token}-{registry}")


class NotAProvider:
    pass


def test_repr_hides_password() -> None:
    credentials = RegistryCredentials(password="secret-value", username="robot")

    assert "secret-value" not in repr(credentials)
    assert "robot" in repr(credentials)


@pytest.mark.parametrize(
    ("password", "username"),
    [("", None), (None, None), ("secret", ""), ("secret", 1)],
)
def test_rejects_invalid_credentials(password: Any, username: Any) -> None:
    with pytest.raises(ValueError, match="registry credentials"):
        RegistryCredentials(password=password, username=username)


def test_build_returns_none_or_instance_unchanged() -> None:
    provider = StaticProvider()

    assert build_credential_provider(None) is None
    assert build_credential_provider(provider) is provider


def test_build_from_classpath_and_kwargs() -> None:
    provider = build_credential_provider(
        {"classpath": f"{__name__}.StaticProvider", "kwargs": {"token": "configured"}}
    )

    assert isinstance(provider, StaticProvider)
    assert provider.get_credentials("registry.test").password == "configured-registry.test"


def test_build_azure_provider_from_bundle_configuration() -> None:
    provider = build_credential_provider({"classpath": AZURE_CLASSPATH, "kwargs": {"client_id": "client-id"}})

    assert isinstance(provider, AzureContainerRegistryCredentialProvider)
    assert provider.client_id == "client-id"


@pytest.mark.parametrize(
    ("spec", "error", "match"),
    [
        ("azure", TypeError, "must be a RegistryCredentialProvider or a mapping"),
        ({"classpath": "x.Y", "extra": 1}, ValueError, "unknown keys: extra"),
        ({"classpath": "NoDots"}, ValueError, "dotted path"),
        ({}, ValueError, "dotted path"),
        ({"classpath": f"{__name__}.StaticProvider", "kwargs": []}, TypeError, "kwargs must be a mapping"),
        ({"classpath": f"{__name__}.NotAProvider"}, TypeError, "is not a RegistryCredentialProvider"),
        ({"classpath": f"{__name__}.Missing"}, TypeError, "is not a RegistryCredentialProvider"),
    ],
)
def test_build_rejects_invalid_specs(spec: Any, error: type[Exception], match: str) -> None:
    with pytest.raises(error, match=match):
        build_credential_provider(spec)
