import logging
import os
from pathlib import Path


def _get(key, default=""):
    # In envs where Airflow db is unreachable (e.g withing notebooks), we can't access the variables
    # so we use ad hoc env vars
    try:
        from airflow.sdk import Variable

        return Variable.get(key, default=default)
    except Exception:
        logging.warning(
            f"Could not retrieve `{key}` from Airflow variables, loading from env"
        )
        return os.environ.get(key.upper(), default)


# Global
# This file lives at the root of the `datagouv_dags` package. DATAGOUV_DAGS_DIR
# is that package directory: all DAG assets (config.json, sql/, scripts,
# notebooks...) are resolved relative to it.
DATAGOUV_DAGS_DIR = f"{Path(__file__).resolve().parent}/"
# DATAGOUV_DAGS_ROOT is the git checkout root (one level above), needed only
# where the Python import root itself is required (notebook sys.path, platform
# layout inference). Both are located from the file, so they do not depend on
# an Airflow variable being correctly configured on the platform.
DATAGOUV_DAGS_ROOT = f"{Path(__file__).resolve().parent.parent}/"
AIRFLOW_DAG_TMP = _get("AIRFLOW_DAG_TMP", "/tmp/")
AIRFLOW_ENV = _get("AIRFLOW_ENV", "dev")
AIRFLOW_URL = _get("AIRFLOW_URL", "")

# Datagouv
DATAGOUV_SECRET_API_KEY = _get("DATAGOUV_SECRET_API_KEY", "")
DEMO_DATAGOUV_SECRET_API_KEY = _get("DEMO_DATAGOUV_SECRET_API_KEY", "")

# Tchap
TCHAP_BASE_URL = _get("TCHAP_BASE_URL", "")
TCHAP_BOT_TOKEN = _get("TCHAP_BOT_TOKEN", "")
TCHAP_ROOM_DATAENG = _get("TCHAP_ROOM_DATAENG", "")
TCHAP_ROOM_DATAENG_TEST = _get("TCHAP_ROOM_DATAENG_TEST", "")
TCHAP_ROOM_ACTIVITES = _get("TCHAP_ROOM_ACTIVITES", "")
TCHAP_ROOM_MODERATION_NOUVEAUTES = _get("TCHAP_ROOM_MODERATION_NOUVEAUTES", "")

# S3
S3_BUCKET_DATA_PIPELINE = _get("S3_BUCKET_DATA_PIPELINE", "")
S3_BUCKET_DATA_PIPELINE_OPEN = _get("S3_BUCKET_DATA_PIPELINE_OPEN", "")
S3_BUCKET_INFRA = _get("S3_BUCKET_INFRA", "")
S3_BUCKET_PNT = _get("S3_BUCKET_PNT", "")

# INSEE
INSEE_BASE_URL = _get("INSEE_BASE_URL", "")
SECRET_INSEE_LOGIN = _get("SECRET_INSEE_LOGIN", "")
SECRET_INSEE_PASSWORD = _get("SECRET_INSEE_PASSWORD", "")

# Twitter
TWITTER_CONSUMER_KEY = _get("TWITTER_CONSUMER_KEY", "")
TWITTER_CONSUMER_KEY_SECRET = _get("TWITTER_CONSUMER_KEY_SECRET", "")
TWITTER_ACCESS_TOKEN = _get("TWITTER_ACCESS_TOKEN", "")
TWITTER_SECRET_TOKEN = _get("TWITTER_SECRET_TOKEN", "")

# emails
SECRET_MAIL_DATAGOUV_BOT_USER = _get("SECRET_MAIL_DATAGOUV_BOT_USER", "")
SECRET_MAIL_DATAGOUV_BOT_PASSWORD = _get("SECRET_MAIL_DATAGOUV_BOT_PASSWORD", "")
SECRET_MAIL_DATAGOUV_BOT_RECIPIENTS_PROD = _get(
    "SECRET_MAIL_DATAGOUV_BOT_RECIPIENTS_PROD", ""
).split(",")

# meteo
SECRET_FTP_METEO_USER = _get("SECRET_FTP_METEO_USER", "")
SECRET_FTP_METEO_PASSWORD = _get("SECRET_FTP_METEO_PASSWORD", "")
SECRET_FTP_METEO_ADDRESS = _get("SECRET_FTP_METEO_ADDRESS", "")
METEO_PNT_APPLICATION_ID = _get("METEO_PNT_APPLICATION_ID", "")

# notion
SECRET_NOTION_KEY_IMPACT = _get("SECRET_NOTION_KEY_IMPACT", "")

# grist
GRIST_API_URL = _get("GRIST_API_URL", "")
SECRET_GRIST_API_KEY = _get("SECRET_GRIST_API_KEY", "")

# sentry
SECRET_SENTRY_API_TOKEN = _get("SECRET_SENTRY_API_TOKEN", "")
SENTRY_BASE_URL = _get("SENTRY_BASE_URL", "")

# crisp
CRISP_WEBSITE_ID = _get("CRISP_WEBSITE_ID", "")
CRISP_PLUGIN_ID = _get("CRISP_PLUGIN_ID", "")
CRISP_PLUGIN_TOKEN = _get("CRISP_PLUGIN_TOKEN", "")
CRISP_USER_ID = _get("CRISP_USER_ID", "")
CRISP_USER_TOKEN = _get("CRISP_USER_TOKEN", "")
