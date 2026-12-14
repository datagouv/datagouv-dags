"""Shared pytest setup for the whole repository.

The Airflow runtime and ``datagouv-client`` are real dependencies. Only a few
side effects are neutralized: the ``airflow.sdk.task`` decorator is replaced by
an identity passthrough (tests call task functions directly),
``datagouv_dags.config`` is stubbed with synthetic values (it would otherwise
read Airflow Variables/secrets), and ``simple_connection_retry`` is an identity
passthrough so tests that assert on raised exceptions do not wait through the
real exponential backoff.

Airflow is pulled in through ``importlib`` (not a bare ``import`` statement) so
that mypy analyzes the package without following the whole Airflow type graph.
"""

import importlib
import sys
from pathlib import Path
from typing import Any

package_dir = Path(__file__).resolve().parent


def _task_passthrough(fn=None, **kwargs):
    if fn is not None:
        return fn

    def decorator(f):
        return f

    return decorator


# Neutralize only the ``@task`` decorator of the real Airflow runtime.
_airflow_sdk: Any = importlib.import_module("airflow.sdk")
_airflow_sdk.task = _task_passthrough

# Stub ``datagouv_dags.config`` with synthetic values.
_stub_config: Any = __import__("datagouv_dags.config", fromlist=[""])
_stub_config.DATAGOUV_DAGS_DIR = f"{package_dir}/"
_stub_config.DATAGOUV_DAGS_ROOT = f"{package_dir.parent}/"
_stub_config.AIRFLOW_DAG_TMP = "/tmp/"
_stub_config.AIRFLOW_ENV = "dev"
_stub_config.AIRFLOW_URL = "http://test-airflow"
_stub_config.DATAGOUV_SECRET_API_KEY = "test-key"
_stub_config.DEMO_DATAGOUV_SECRET_API_KEY = "test-demo-key"
_stub_config.METEO_PNT_APPLICATION_ID = "test-meteo-id"
_stub_config.S3_BUCKET_DATA_PIPELINE = "test-bucket"
_stub_config.S3_BUCKET_DATA_PIPELINE_OPEN = "test-open-bucket"
_stub_config.S3_BUCKET_PNT = "test-pnt-bucket"
_stub_config.S3_BUCKET_INFRA = "test-infra-bucket"
_stub_config.TCHAP_BASE_URL = "https://matrix.agent.dinum.tchap.gouv.fr"
_stub_config.TCHAP_BOT_TOKEN = "test-token"
_stub_config.TCHAP_ROOM_ACTIVITES = "!test:agent.dinum.tchap.gouv.fr"
_stub_config.TCHAP_ROOM_DATAENG = "!prod:agent.dinum.tchap.gouv.fr"
_stub_config.TCHAP_ROOM_DATAENG_TEST = "!test:agent.dinum.tchap.gouv.fr"
_stub_config.TCHAP_ROOM_MODERATION_NOUVEAUTES = "!test:agent.dinum.tchap.gouv.fr"
_stub_config.CRISP_PLUGIN_ID = "test-plugin-id"
_stub_config.CRISP_PLUGIN_TOKEN = "test-plugin-token"
_stub_config.CRISP_USER_ID = "test-user-id"
_stub_config.CRISP_USER_TOKEN = "test-user-token"
_stub_config.CRISP_WEBSITE_ID = "test-website-id"
_stub_config.MATTERMOST_DATAGOUV_DATAENG = "test-url"
_stub_config.MATTERMOST_DATAGOUV_DATAENG_TEST = "test-url-test"
_stub_config.SECRET_NOTION_KEY_IMPACT = "test-notion-key"
_stub_config.SECRET_SENTRY_API_TOKEN = "test-sentry-token"
_stub_config.SENTRY_BASE_URL = "https://sentry.example.com/"
_stub_config.SECRET_MAIL_DATAGOUV_BOT_PASSWORD = "test-password"
_stub_config.SECRET_MAIL_DATAGOUV_BOT_RECIPIENTS_PROD = "test@example.com"
_stub_config.SECRET_MAIL_DATAGOUV_BOT_USER = "test@example.com"
_stub_config.TWITTER_ACCESS_TOKEN = "test-access-token"
_stub_config.TWITTER_CONSUMER_KEY = "test-consumer-key"
_stub_config.TWITTER_CONSUMER_KEY_SECRET = "test-consumer-key-secret"
_stub_config.TWITTER_SECRET_TOKEN = "test-secret-token"
_stub_config.GRIST_API_URL = "http://test-grist/api/"
_stub_config.SECRET_GRIST_API_KEY = "test-grist-key"
_stub_config.SECRET_FTP_METEO_ADDRESS = "test-ftp-meteo"
_stub_config.SECRET_FTP_METEO_PASSWORD = "test-password"
_stub_config.SECRET_FTP_METEO_USER = "test-user"
sys.modules["datagouv_dags.config"] = _stub_config

# Keep the real retry builder (utils.datagouv_pagination exercises it) but make
# the side-effecting ``simple_connection_retry`` an identity passthrough.
# Without this, test_s3's ``raises_on_missing_prefix`` and meteo's
# ``raises_on_other_status`` wait through the real 5x exponential backoff
# (10s -> 60s) before the exception reaches the test (130s each).
_real_retry: Any = importlib.import_module("datagouv_dags.utils.retry")
_real_retry.simple_connection_retry = lambda f: f
