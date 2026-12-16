 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Registry credentials
====================

By default the ORAS Hook and the ORAS Dag bundle authenticate with an
:doc:`ORAS Connection <connections/oras>`, or pull anonymously when no Connection is configured.
A registry credential provider instead supplies credentials when each registry command runs, so no
password or Kubernetes Secret has to be stored for the registry.

Pass a :class:`~airflow.providers.cncf.oras.credentials.base.RegistryCredentialProvider` as
``credential_provider``. In a Dag bundle configuration, use a mapping with the provider's
``classpath`` and optional ``kwargs``. A provider cannot be combined with ORAS Connection
credentials.

Azure Container Registry with Microsoft Entra ID
------------------------------------------------

:class:`~airflow.providers.cncf.oras.credentials.azure.AzureContainerRegistryCredentialProvider`
authenticates to Azure Container Registry without a stored secret. Install the ``azure`` extra:

.. code-block:: bash

    pip install 'apache-airflow-providers-cncf-oras[azure]'

Before each registry command, the provider:

1. gets a Microsoft Entra access token for ``https://containerregistry.azure.net/.default``;
2. exchanges it at the registry's ``/oauth2/exchange`` endpoint for a registry refresh token; and
3. returns the refresh token, which the ORAS Hook passes to ORAS as an identity token over
   standard input.

The token is masked in logs and is never written to disk or passed on the command line. Resolving a
pinned digest does not request a token. The token exchange does not follow redirects.

By default the access token comes from ``DefaultAzureCredential``, which uses
`Microsoft Entra Workload ID <https://learn.microsoft.com/azure/aks/workload-identity-overview>`__
on AKS. Set ``client_id`` to select a specific managed identity or application. For Workload ID:

* enable workload identity on the cluster and federate a Kubernetes service account with a
  Microsoft Entra identity;
* run the Dag processor and worker pods with that service account and the label
  ``azure.workload.identity/use: "true"``; and
* allow the identity to pull from the registry, for example with the ``AcrPull`` role.

.. code-block:: bash

    export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
      {
        "name": "published-dags",
        "classpath": "airflow.providers.cncf.oras.bundles.oras.OrasDagBundle",
        "kwargs": {
          "repository": "example.azurecr.io/airflow/dags",
          "tracking_ref": "production",
          "credential_provider": {
            "classpath": "airflow.providers.cncf.oras.credentials.azure.AzureContainerRegistryCredentialProvider",
            "kwargs": {"client_id": "00000000-0000-0000-0000-000000000000"}
          }
        }
      }
    ]'

Every component that loads the bundle, including workers, needs the same identity setup. Change
``scope`` only for a sovereign cloud.

Custom providers
----------------

Subclass :class:`~airflow.providers.cncf.oras.credentials.base.RegistryCredentialProvider` to
support another registry or identity system. Return
:class:`~airflow.providers.cncf.oras.credentials.base.RegistryCredentials` with a ``username`` and
``password`` for basic authentication, or with only a ``password`` to send it as an identity token.
The hook calls ``get_credentials`` before every registry command, so short-lived tokens work.

.. code-block:: python

    from airflow.providers.cncf.oras.credentials.base import RegistryCredentialProvider, RegistryCredentials


    class ExampleCredentialProvider(RegistryCredentialProvider):
        def get_credentials(self, registry: str) -> RegistryCredentials:
            return RegistryCredentials(password=fetch_identity_token(registry))

The provider class is selected by the Hook arguments or the Dag bundle configuration, which the
Airflow deployment controls, and not by a Connection. Only reference classes you trust: they run in
the Dag processor and worker processes.
