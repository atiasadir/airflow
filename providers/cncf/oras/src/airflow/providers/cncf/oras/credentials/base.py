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

"""Registry credential providers for the ORAS hook."""

from __future__ import annotations

import importlib
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RegistryCredentials:
    """
    Credentials for one ORAS CLI command.

    :param password: Registry password, or an identity token when ``username`` is not set.
    :param username: Username for basic authentication.
    """

    password: str = field(repr=False)
    username: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.password, str) or not self.password:
            raise ValueError("registry credentials must include a non-empty password or identity token")
        if self.username is not None and (not isinstance(self.username, str) or not self.username):
            raise ValueError("registry credentials username must be a non-empty string")


class RegistryCredentialProvider(ABC):
    """
    Supply registry credentials to :class:`~airflow.providers.cncf.oras.hooks.oras.OrasHook`.

    The hook calls :meth:`get_credentials` before every ORAS CLI command, so implementations can
    return short-lived tokens. The hook passes them to ORAS over standard input and does not keep them.
    """

    @abstractmethod
    def get_credentials(self, registry: str) -> RegistryCredentials:
        """
        Return credentials for *registry*.

        :param registry: Normalized registry authority, such as ``example.azurecr.io``.
        """


def build_credential_provider(
    spec: RegistryCredentialProvider | Mapping[str, Any] | None,
) -> RegistryCredentialProvider | None:
    """
    Return the registry credential provider described by *spec*.

    *spec* is ``None``, a provider instance, or a mapping as used in
    ``[dag_processor] dag_bundle_config_list``: ``classpath`` names a
    :class:`RegistryCredentialProvider` subclass, and the optional ``kwargs`` mapping is passed to
    its constructor.
    """
    if spec is None or isinstance(spec, RegistryCredentialProvider):
        return spec
    if not isinstance(spec, Mapping):
        raise TypeError("credential_provider must be a RegistryCredentialProvider or a mapping")
    unknown_keys = sorted(str(key) for key in spec if key not in ("classpath", "kwargs"))
    if unknown_keys:
        raise ValueError(f"credential_provider has unknown keys: {', '.join(unknown_keys)}")
    classpath = spec.get("classpath")
    if not isinstance(classpath, str) or "." not in classpath.strip("."):
        raise ValueError("credential_provider classpath must be a dotted path to a class")
    kwargs = spec.get("kwargs", {})
    if not isinstance(kwargs, Mapping):
        raise TypeError("credential_provider kwargs must be a mapping")
    module_name, _, class_name = classpath.rpartition(".")
    provider_class = getattr(importlib.import_module(module_name), class_name, None)
    if not isinstance(provider_class, type) or not issubclass(provider_class, RegistryCredentialProvider):
        raise TypeError(f"credential_provider classpath {classpath!r} is not a RegistryCredentialProvider")
    return provider_class(**kwargs)
