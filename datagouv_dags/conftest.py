"""Shared pytest setup for the whole repository.

Tests import DAG code as ``datagouv_dags.<...>``. The ``pythonpath``
setting (see ``[tool.pytest.ini_options]`` in ``pyproject.toml``) puts the
repository root on ``sys.path``, where the ``datagouv_dags/`` package lives, so
the package resolves without per-suite hacks.

External dependencies and side-effecting modules are stubbed once here so that
unit tests can import DAG modules without an Airflow runtime, network access or
credentials. Modules under test (``utils.format``, ``utils.utils``, ...) are
left untouched.
"""

import importlib
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

package_dir = Path(__file__).resolve().parent


def _stub_module(name: str, **attrs) -> types.ModuleType:
    """Register a fake module in sys.modules."""
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    sys.modules[name] = module
    return module


def _task_passthrough(fn=None, **kwargs):
    if fn is not None:
        return fn

    def decorator(f):
        return f

    return decorator


# --- Airflow runtime ---
_stub_module("airflow")
_stub_module("airflow.sdk", task=_task_passthrough, Variable=MagicMock())
_stub_module("airflow.sdk.definitions")
_fake_state = type("State", (), {"SUCCESS": "success", "FAILED": "failed"})
_stub_module("airflow.utils", state=None)
_stub_module("airflow.utils.state", State=_fake_state)

# --- datagouv_dags.config ---
_stub_module(
    "datagouv_dags.config",
    DATAGOUV_DAGS_DIR=f"{package_dir}/",
    DATAGOUV_DAGS_ROOT=f"{package_dir.parent}/",
    AIRFLOW_DAG_TMP="/tmp/",
    AIRFLOW_ENV="dev",
    AIRFLOW_URL="http://test-airflow",
    DATAGOUV_SECRET_API_KEY="test-key",
    DEMO_DATAGOUV_SECRET_API_KEY="test-demo-key",
    METEO_PNT_APPLICATION_ID="test-meteo-id",
    S3_BUCKET_DATA_PIPELINE="test-bucket",
    S3_BUCKET_DATA_PIPELINE_OPEN="test-open-bucket",
    S3_BUCKET_PNT="test-pnt-bucket",
    S3_BUCKET_INFRA="test-infra-bucket",
    TCHAP_ROOM_ACTIVITES="test-room",
    TCHAP_ROOM_DATAENG="test-room",
    TCHAP_ROOM_MODERATION_NOUVEAUTES="test-room",
    GRIST_API_URL="http://test-grist/api/",
    SECRET_GRIST_API_KEY="test-grist-key",
    SECRET_FTP_METEO_ADDRESS="test-ftp-meteo",
    SECRET_FTP_METEO_PASSWORD="test-password",
    SECRET_FTP_METEO_USER="test-user",
)

# --- datagouv client library ---
_stub_module("datagouv", Dataset=MagicMock(), Resource=MagicMock)

# --- utils modules with side effects or external dependencies ---
_stub_module(
    "datagouv_dags.utils.airflow",
    AirflowAPI=MagicMock(paginate=staticmethod(lambda *args, **kwargs: [])),
)
_stub_module(
    "datagouv_dags.utils.conversions",
    csv_to_csvgz=MagicMock(),
    csv_to_geoparquet=MagicMock(),
    csv_to_parquet=MagicMock(),
)
_stub_module(
    "datagouv_dags.utils.crisp",
    get_all_conversations=MagicMock(),
    get_all_spam_conversations=MagicMock(),
)
_stub_module(
    "datagouv_dags.utils.datagouv",
    DATAGOUV_MATOMO_ID="test-matomo-id",
    SPAM_WORDS=[],
    VALIDATA_BASE_URL="https://api.validata.etalab.studio/",
    check_duplicated_orga=MagicMock(),
    demo_client=MagicMock(),
    get_awaiting_spam_comments=MagicMock(),
    get_last_items=MagicMock(),
    get_latest_comments=MagicMock(),
    local_client=MagicMock(),
    prod_client=MagicMock(),
)
_stub_module("datagouv_dags.utils.postgres", PostgresClient=MagicMock())
# Keep the lightweight identity passthrough for simple_connection_retry (task
# modules import it, we do not want real retries with backoff during tests) but
# expose the real retry builder so that utils.datagouv_pagination can build a
# genuine tenacity decorator and be exercised by its own test suite.
_real_retry = importlib.import_module("datagouv_dags.utils.retry")
_stub_module(
    "datagouv_dags.utils.retry",
    simple_connection_retry=lambda f: f,
    RequestRetry=MagicMock(),
    _simple_connection_retry=_real_retry._simple_connection_retry,
    retry_on=_real_retry.retry_on,
)
_stub_module("datagouv_dags.utils.download", download_files=MagicMock())
# Keep the real filesystem helpers (tested by the metrics suite) but avoid
# instantiating File, which probes the filesystem and calls libmagic.
_filesystem = importlib.import_module("datagouv_dags.utils.filesystem")
setattr(_filesystem, "File", MagicMock())
_stub_module(
    "datagouv_dags.utils.s3",
    S3Client=MagicMock(),
    S3ClientKwargs=dict,
)
_stub_module("datagouv_dags.utils.sftp", SFTPClient=MagicMock())
_stub_module("datagouv_dags.utils.tchap", send_message=MagicMock())
_stub_module(
    "datagouv_dags.utils.tasks",
    # importing utils.tasks drags in airflow, which is not available in the
    # unit-test runtime; short-circuit helpers are faked here instead.
    force_rebuild_requested=lambda dag_run=None, context="": False,
    clean_up_folder=MagicMock(),
)

# --- Heavy geoloc helpers, mocked to keep task_functions importable ---
# cadastre_index is imported for real so its pure helpers stay testable; only the
# IO entry point task_functions calls is mocked.
_geoloc_utils = "datagouv_dags.data_processing.dvf.geoloc.utils"
_cadastre_index = importlib.import_module(f"{_geoloc_utils}.cadastre_index")
setattr(_cadastre_index, "enrich_with_cadastre", MagicMock())
_stub_module(f"{_geoloc_utils}.yearly_enrich", enrich_year=MagicMock())
