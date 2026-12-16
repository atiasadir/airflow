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

import json
import subprocess
from types import SimpleNamespace
from typing import Any

import pytest

import airflow.providers.cncf.oras.hooks.oras as hook_module
from airflow.providers.cncf.oras.credentials.base import RegistryCredentialProvider, RegistryCredentials
from airflow.providers.cncf.oras.hooks.oras import OrasHook

DIGEST = "sha256:" + "a" * 64
REPOSITORY = "registry.test/example/dags"


class SequenceProvider(RegistryCredentialProvider):
    def __init__(self, *credentials: Any) -> None:
        self.credentials = list(credentials)
        self.registries: list[str] = []

    def get_credentials(self, registry: str) -> Any:
        self.registries.append(registry)
        return self.credentials.pop(0)


@pytest.fixture
def captured_runs(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    monkeypatch.setattr(hook_module, "get_oras_executable", lambda: "oras")
    runs: list[dict[str, Any]] = []

    def run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        runs.append({"command": command, **kwargs})
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps({"digest": DIGEST}), stderr="")

    monkeypatch.setattr(subprocess, "run", run)
    return runs


def use_connection(monkeypatch: pytest.MonkeyPatch, **values: Any) -> None:
    connection = SimpleNamespace(
        **{
            "host": "registry.test",
            "port": None,
            "login": None,
            "password": None,
            "extra_dejson": {},
            **values,
        }
    )
    monkeypatch.setattr(OrasHook, "get_connection", lambda self, conn_id: connection)


def test_fresh_identity_token_is_requested_for_every_command(
    captured_runs: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    masked: list[str] = []
    monkeypatch.setattr(hook_module, "mask_secret", masked.append)
    provider = SequenceProvider(
        RegistryCredentials(password="token-1"), RegistryCredentials(password="token-2")
    )
    hook = OrasHook(repository=REPOSITORY, oras_conn_id=None, credential_provider=provider)

    hook.resolve("latest")
    hook.resolve("stable")

    assert provider.registries == ["registry.test", "registry.test"]
    assert masked == ["token-1", "token-2"]
    assert [run["input"] for run in captured_runs] == ["token-1\n", "token-2\n"]
    for run in captured_runs:
        assert "--identity-token-stdin" in run["command"]
        assert "--username" not in run["command"]
        assert not {"token-1", "token-2"} & set(run["command"])
    assert hook.password is None


def test_basic_auth_credentials_use_password_stdin(captured_runs: list[dict[str, Any]]) -> None:
    provider = SequenceProvider(RegistryCredentials(password="robot-secret", username="robot"))
    hook = OrasHook(repository=REPOSITORY, oras_conn_id=None, credential_provider=provider)

    hook.resolve("latest")

    command = captured_runs[0]["command"]
    assert command[4:7] == ["--username", "robot", "--password-stdin"]
    assert "robot-secret" not in command
    assert captured_runs[0]["input"] == "robot-secret\n"


def test_pinned_digest_does_not_request_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        subprocess, "run", lambda *_args, **_kwargs: pytest.fail("ORAS should not be invoked")
    )
    provider = SequenceProvider()
    hook = OrasHook(repository=REPOSITORY, oras_conn_id=None, credential_provider=provider)

    assert hook.resolve(DIGEST) == DIGEST
    assert provider.registries == []


def test_connection_without_credentials_can_be_combined(
    captured_runs: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    use_connection(monkeypatch)
    hook = OrasHook(
        repository=REPOSITORY, credential_provider=SequenceProvider(RegistryCredentials(password="token"))
    )

    hook.resolve("latest")

    assert captured_runs[0]["input"] == "token\n"


def test_connection_credentials_cannot_be_combined(monkeypatch: pytest.MonkeyPatch) -> None:
    use_connection(monkeypatch, password="stored-secret")

    with pytest.raises(ValueError, match="cannot be combined with a credential_provider"):
        OrasHook(repository=REPOSITORY, credential_provider=SequenceProvider())


def test_hook_requires_a_provider_instance() -> None:
    configuration: Any = {"classpath": "example.Provider"}

    with pytest.raises(TypeError, match="must be a RegistryCredentialProvider"):
        OrasHook(repository=REPOSITORY, oras_conn_id=None, credential_provider=configuration)


def test_provider_must_return_registry_credentials(captured_runs: list[dict[str, Any]]) -> None:
    provider = SequenceProvider({"password": "token"})
    hook = OrasHook(repository=REPOSITORY, oras_conn_id=None, credential_provider=provider)

    with pytest.raises(TypeError, match="must return RegistryCredentials"):
        hook.resolve("latest")

    assert captured_runs == []


def test_cli_error_redacts_provider_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hook_module, "get_oras_executable", lambda: "oras")
    monkeypatch.setattr(hook_module, "redact", lambda detail: detail)

    def fail(command: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="denied registry-token")

    monkeypatch.setattr(subprocess, "run", fail)
    provider = SequenceProvider(RegistryCredentials(password="registry-token"))
    hook = OrasHook(repository=REPOSITORY, oras_conn_id=None, credential_provider=provider)

    with pytest.raises(RuntimeError, match="denied") as raised:
        hook.resolve("latest")

    assert "registry-token" not in str(raised.value)
