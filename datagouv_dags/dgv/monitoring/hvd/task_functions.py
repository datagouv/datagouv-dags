import logging
from collections.abc import Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from io import StringIO

import pandas as pd
import requests
from airflow.sdk import task
from tenacity import RetryCallState, wait_exponential
from unidecode import unidecode

from datagouv_dags.config import (
    AIRFLOW_DAG_TMP,
    AIRFLOW_ENV,
    S3_BUCKET_DATA_PIPELINE_OPEN,
    TCHAP_ROOM_MODERATION_NOUVEAUTES,
)
from datagouv_dags.utils.filesystem import File
from datagouv_dags.utils.grist import (
    GristTable,
    get_unique_values_from_multiple_choice_column,
)
from datagouv_dags.utils.retry import (
    TRANSIENT_STATUS_CODES,
    TransientHTTPError,
    is_retryable_transient,
    retry_on,
)
from datagouv_dags.utils.s3 import S3Client
from datagouv_dags.utils.tchap import send_message

DAG_NAME = "dgv_hvd"
TMP_FOLDER = f"{AIRFLOW_DAG_TMP}{DAG_NAME}/"
DOC_ID = "eJxok2H2va3E" if AIRFLOW_ENV == "prod" else "fdg8zhb22dTp"
table = GristTable(DOC_ID, "Hvd_metadata_res")


# %% Recap HVD
def slugify(s):
    return unidecode(s.lower().replace(" ", "-").replace("'", "-"))


def has_unavailable_resources(dataset_id: str, df_resources: pd.DataFrame) -> bool:
    dataset_resources = df_resources.loc[df_resources["dataset.id"] == dataset_id]
    for _, row in dataset_resources.iterrows():
        r = requests.head(row["url"])
        if not r.ok:
            return True
    return False


@task()
def get_hvd(**context):
    logging.info("Getting suivi ouverture")
    df_ouverture = table.to_dataframe(
        columns_labels=False,
        usecols=[
            "title",
            "url",
            "hvd_name",
            "hvd_category",
            "organization",
            "endpoint_url_datagouv",
            "contact_point_datagouv",
            "endpoint_description_datagouv",
            "status_telechargement_automatique",
            "status_api_automatique",
        ],
    )

    logging.info("Getting datasets catalog")
    df_datasets = pd.read_csv(
        "https://www.data.gouv.fr/api/1/datasets/r/f868cca6-8da1-4369-a78d-47463f19a9a3",
        sep=";",
        usecols=["url", "tags", "organization_id", "license", "id"],
    )

    logging.info("Merging")
    df_merge = pd.merge(
        df_ouverture,
        df_datasets,
        on="url",
        how="left",
    )

    logging.info("Getting HVD datasets with unavailable resources")
    df_resources = pd.read_csv(
        "https://www.data.gouv.fr/api/1/datasets/r/4babf5f2-6a9c-45b5-9144-ca5eae6a7a6d",
        sep=";",
        usecols=["dataset.id", "url"],
    )
    df_merge["has_unavailable_resources"] = df_merge["id"].apply(
        lambda dataset_id: has_unavailable_resources(dataset_id, df_resources)
    )

    valid_statuses = [
        "Disponible sur data.gouv.fr",
        "Partiellement disponible",
        "Non requis",
    ]
    df_merge = df_merge.loc[
        (
            df_merge["status_telechargement_automatique"].isin(valid_statuses)
            | df_merge["status_api_automatique"].isin(valid_statuses)
        ),
        [
            "title",
            "url",
            "hvd_name",
            "hvd_category",
            "organization",
            "organization_id",
            "license",
            "endpoint_url_datagouv",
            "contact_point_datagouv",
            "endpoint_description_datagouv",
            "has_unavailable_resources",
        ],
    ]
    logging.info(df_merge)
    filename = f"hvd_{datetime.now().strftime('%Y-%m-%d')}.csv"
    df_merge.to_csv(f"{TMP_FOLDER}{filename}", index=False)
    context["ti"].xcom_push(key="filename", value=filename)


@task()
def send_to_s3(**context):
    filename = context["ti"].xcom_pull(key="filename", task_ids="get_hvd")
    S3Client(bucket=S3_BUCKET_DATA_PIPELINE_OPEN).send_file(
        File(
            source_path=TMP_FOLDER,
            source_name=filename,
            dest_path="hvd/",
            dest_name=filename,
        ),
        ignore_airflow_env=True,
        is_public=True,
    )


def markdown_item(row):
    category = row["hvd_category"]
    cat_item = (
        f"tagué : _{category}_"
        if isinstance(category, str)
        else "⚠️ tag manquant sur data.gouv"
    )
    hvd = row["hvd_name"]
    hvd_item = (
        f"HVD : _{hvd}_"
        if isinstance(hvd, str)
        else "⚠️ HVD non renseigné sur ouverture"
    )
    return (
        f"- [{row['title']}]({row['url']})\n"
        f"   - publié par [{row['organization']}]"
        f"(https://www.data.gouv.fr/organizations/{row['organization_id']}/)\n"
        f"   - {cat_item}\n"
        f"   - {hvd_item}\n"
    )


@task()
def notification(**context):
    filename = context["ti"].xcom_pull(key="filename", task_ids="get_hvd")
    s3_open = S3Client(bucket=S3_BUCKET_DATA_PIPELINE_OPEN)
    s3_files = sorted(s3_open.get_files_from_prefix("hvd/", ignore_airflow_env=True))
    logging.info(s3_files)
    if len(s3_files) == 1:
        return
    all_hvd_names = set(
        GristTable(DOC_ID, "Hvd_names").to_dataframe(columns_labels=False)["hvd_name"]
    )
    goal = len(all_hvd_names)

    previous_week = pd.read_csv(StringIO(s3_open.get_file_content(s3_files[-2])))
    this_week = pd.read_csv(f"{TMP_FOLDER}{filename}")
    this_week["hvd_name"] = this_week["hvd_name"].apply(
        lambda str_list: eval(str_list) if isinstance(str_list, str) else []
    )

    new = this_week.loc[
        (~this_week["title"].isin(previous_week["title"]))
        & (~this_week["title"].isna())
    ]
    removed = previous_week.loc[
        (~previous_week["title"].isin(this_week["title"]))
        & (~previous_week["title"].isna())
    ]

    message = "#### 🇪🇺 🦋 Suivi HVD\n"
    hvds = get_unique_values_from_multiple_choice_column(this_week["hvd_name"])

    if len(hvds) == goal:
        message += f"# 🎉 🎉 {len(hvds)}/{goal} HVD référencés 🎉 🎉 "
    else:
        message += f"{len(hvds)}/{goal} HVD référencés, "
    message += f"soit {round(len(hvds) / goal * 100, 1)}% "
    message += f"et un total de {this_week['url'].nunique()} JdD "
    message += "([⬇️ télécharger le dernier fichier]"
    message += f"({s3_open.get_file_url('hvd/' + filename)}))\n\n"
    if len(new):
        message += (
            f"➕️ {len(new)} JDD (pour {len(get_unique_values_from_multiple_choice_column(new['hvd_name']))} HVD) "
            "par rapport à la semaine dernière\n\n"
        )
        for _, row in new.iterrows():
            message += markdown_item(row)
    if len(removed):
        if len(new):
            message += "\n\n"
        message += (
            f"➖️ {len(removed)} JDD (pour {len(get_unique_values_from_multiple_choice_column(['hvd_name']))} HVD) "
            "par rapport à la semaine dernière\n\n"
        )
        for _, row in removed.iterrows():
            message += markdown_item(row)

    if not (len(new) or len(removed)):
        # could also delete the latest file
        message += "Pas de changement par rapport à la semaine dernière\n\n"

    df_ouverture = table.to_dataframe(columns_labels=False)
    for col in [
        "hvd_category",
        "endpoint_url_datagouv",
        "contact_point_datagouv",
        "endpoint_description_datagouv",
    ]:
        df_ouverture[col] = df_ouverture[col].fillna("")

    pct_cat_hvd = round(
        len(df_ouverture.loc[df_ouverture["hvd_category"] != ""])
        / len(df_ouverture)
        * 100,
        1,
    )
    pct_api = round(
        len(df_ouverture.loc[df_ouverture["endpoint_url_datagouv"] != ""])
        / len(df_ouverture)
        * 100,
        1,
    )
    pct_contact_point = round(
        len(
            df_ouverture.loc[
                (df_ouverture["endpoint_url_datagouv"] != "")
                & (df_ouverture["contact_point_datagouv"] != "")
            ]
        )
        / len(df_ouverture.loc[df_ouverture["endpoint_url_datagouv"] != ""])
        * 100,
        1,
    )
    pct_endpoint_doc = round(
        len(
            df_ouverture.loc[
                (df_ouverture["endpoint_url_datagouv"] != "")
                & (df_ouverture["endpoint_description_datagouv"] != "")
            ]
        )
        / len(df_ouverture.loc[df_ouverture["endpoint_url_datagouv"] != ""])
        * 100,
        1,
    )

    message += f"\n- {pct_cat_hvd}% ont une catégorie HVD renseignée"
    message += f"\n- {pct_api}% ont au moins une API"

    message += f"\n- {pct_contact_point}% des APIs ont un point de contact"
    message += f"\n- {pct_endpoint_doc}% des APIs ont un endpoint de documentation"

    missing_hvd_name = df_ouverture.loc[df_ouverture["hvd_name"].isna()]
    if len(missing_hvd_name):
        message += f"\n\n{len(missing_hvd_name)} jeux de données n'ont pas d'ensemble de données renseigné :\n"
    for _, row in missing_hvd_name.iterrows():
        message += f"\n- [{row['title']}]({row['url']}) de {row['organization']}"

    missing_hvd_tag = df_ouverture.loc[
        df_ouverture["missing_hvd_tag"] == "True"
    ].reset_index(drop=True)
    if len(missing_hvd_tag):
        message += (
            f"\n\n{len(missing_hvd_tag)} jeux de données ne sont plus identifiés "
            "parmi les JDDs taggés HVD (perte de tag, archivage ou suppression) :\n"
        )
    threshold = 50
    for _, row in missing_hvd_tag.iloc[:threshold].iterrows():
        message += f"\n- [{row['title']}]({row['url']}) de {row['organization']}"
    if len(missing_hvd_tag) > threshold:
        message += "\n - ... (voir grist pour la liste complète)"

    have_unavailable_resources = this_week.loc[this_week["has_unavailable_resources"]]
    if len(have_unavailable_resources):
        message += f"\n\n{len(have_unavailable_resources)} HVD ont des ressources inaccessibles :\n"
    for _, row in have_unavailable_resources.iterrows():
        message += f"\n- [{row['title']}]({row['url']}) de {row['organization']}"
    send_message(message, TCHAP_ROOM_MODERATION_NOUVEAUTES)


# %% Grist
HVD_CATEGORIES = [
    "meteorologiques",
    "entreprises-et-propriete-dentreprises",
    "geospatiales",
    "mobilite",
    "observation-de-la-terre-et-environnement",
    "statistiques",
]
API_TABULAIRE_ID = "673b0e6774a23d9eac2af8ce"


def get_hvd_category_from_tags(tags):
    # "L" is because the column is "multiple choices" in Grist
    if not tags:
        return "L"
    tags = tags.split(",")
    return ";".join(
        ["L"]
        + [tag.replace("-", " ").capitalize() for tag in tags if tag in HVD_CATEGORIES]
    )


def get_hvd_categories_from_tags(tags: str) -> list[str]:
    """Return the HVD category slugs carried by a comma-separated tags string.

    HVD categories may need to be derived from granular HVD categories in the future.
    """
    return [tag for tag in tags.split(",") if tag in HVD_CATEGORIES]


def get_certified_organization_ids() -> set[str]:
    """Return the ids of organizations carrying the ``certified`` badge."""
    df_organizations = pd.read_csv(
        "https://www.data.gouv.fr/api/1/datasets/r/b7bbfedc-2448-4135-a6c7-104548d396e7",
        sep=";",
        usecols=["id", "badges"],
    )
    return set(
        df_organizations["id"].loc[
            df_organizations["badges"]
            .fillna("")
            .str.split(",")
            .apply(lambda badges: "certified" in badges)
        ]
    )


class DatagouvApiUnreachable(RuntimeError):
    """The HVD pass cannot continue safely while the data.gouv API is down."""


_MAX_WAIT = 60
_backoff = wait_exponential(multiplier=10, max=_MAX_WAIT)


def _hvd_wait(state: RetryCallState) -> float:
    """Respect Retry-After without sleeping beyond the local retry limit."""
    delay = _backoff(state)
    exc = state.outcome.exception() if state.outcome else None
    if not isinstance(exc, TransientHTTPError):
        return delay
    value = exc.response.headers.get("Retry-After", "").strip()
    if not value:
        return delay
    try:
        if value.isascii() and value.isdigit():
            seconds = float(value)
        else:
            date = parsedate_to_datetime(value)
            if date.tzinfo is None:
                date = date.replace(tzinfo=UTC)
            seconds = (date - datetime.now(UTC)).total_seconds()
    except (ValueError, TypeError, OverflowError):
        return delay
    if seconds > _MAX_WAIT:
        raise DatagouvApiUnreachable(
            f"{exc}: Retry-After exceeds {_MAX_WAIT}s, aborting HVD pass"
        ) from exc
    return max(delay, seconds)


@retry_on(is_retryable_transient, wait=_hvd_wait)
def _request_hvd(get: Callable, url: str, **kwargs) -> requests.Response:
    # One budget for transport and HTTP failures. Wrapping RequestRetry.get
    # here would nest its connection retries inside each HTTP attempt.
    response = get(url, **kwargs)
    status = response.status_code
    if status in TRANSIENT_STATUS_CODES or 500 <= status < 600:
        raise TransientHTTPError(response, f"HTTP {status} for {url}")
    return response


def _fetch_hvd_record(get: Callable | None, url: str, **kwargs) -> requests.Response:
    if get is None:
        get = requests.get
        kwargs["timeout"] = 30
    try:
        return _request_hvd(get, url, **kwargs)
    except (requests.RequestException, TransientHTTPError) as exc:
        raise DatagouvApiUnreachable(
            f"data.gouv API unreachable at {url} after retries "
            f"({type(exc).__name__}: {exc}) — aborting HVD pass"
        ) from exc


def fetch_contact_point(
    url: str,
    get: Callable | None = None,
) -> dict:
    """Fetch the ``contact_point`` of a data.gouv record.

    Returns an empty dict for a missing contact or a non-retryable HTTP
    error. A persistent outage raises ``DatagouvApiUnreachable`` and an
    unexpected payload raises ``RuntimeError``.
    """
    response = _fetch_hvd_record(get, url)
    if not response.ok:
        logging.warning(
            "No contact point for %s: data.gouv API returned HTTP %s",
            url,
            response.status_code,
        )
        return {}
    try:
        contact_point = response.json().get("contact_point")
    except (AttributeError, TypeError, ValueError) as exc:
        raise RuntimeError(
            f"Unexpected payload from {url} (expected JSON with a "
            "'contact_point' key) — this looks like an API contract change "
            "rather than a transient failure"
        ) from exc
    return contact_point if isinstance(contact_point, dict) else {}


def sort_dataservices_by_relevance(
    dataservices: pd.DataFrame,
    dataset_categories: list[str] | None = None,
    dataset_org_id: str | None = None,
    certified_organization_ids: set[str] | None = None,
) -> pd.DataFrame:
    """Order dataservices linked to an HVD dataset by relevance.

    The most relevant dataservice comes first. Ranking keys, in decreasing
    priority:

    - the dataservice is published by the dataset's producer (same
      ``organization_id``),
    - the dataservice is published by a certified organization,
    - the dataservice carries an HVD category of the dataset in its tags,
    - the dataservice has the ``hvd`` tag.

    Ties keep their initial order (stable sort), so the result stays
    deterministic — the initial order is the data.gouv export order.

    The last key (the ``hvd`` tag) only breaks ties *between* dataservices. It
    does not count as a "signal" for the no-signal decision of
    ``dataservice_information``: a service carrying only the ``hvd`` tag (no
    category match, not the producer, not certified) still prefers the dataset's
    own WMS/WFS resources or the generic tabular API over it.
    """
    categories = set(dataset_categories or [])
    certified = certified_organization_ids or set()
    tags = dataservices["tags"].fillna("")
    return dataservices.assign(
        _category_match=tags.str.split(",").apply(
            lambda service_tags: bool(set(service_tags) & categories)
        ),
        _is_producer=dataservices["organization_id"].map(
            lambda org_id: org_id == dataset_org_id
        ),
        _is_certified_org=dataservices["organization_id"].map(
            lambda org_id: org_id in certified
        ),
        _has_hvd_tag=tags.str.split(",").apply(
            lambda service_tags: "hvd" in service_tags
        ),
    ).sort_values(
        by=["_is_producer", "_is_certified_org", "_category_match", "_has_hvd_tag"],
        ascending=[False, False, False, False],
        kind="mergesort",
    )


def find_wms_wfs_resource(
    dataset_resources: pd.DataFrame,
) -> tuple[pd.Series | None, str | None]:
    """Return a dataset's first WMS/WFS resource as ``(row, endpoint_description)``.

    Returns ``(None, None)`` when the dataset has none.

    These are the dataset's own WMS/WFS endpoints: resources that expose a
    service (``request=getcapabilities``, ``wms``/``wfs`` URL or format), i.e.
    a dataservice published in the dataset's resources. Two passes preserve
    the historical preference: a resource whose URL looks like a WMS/WFS
    endpoint (``request=getcapabilities`` or a ``wms``/``wfs`` suffix), then a
    resource whose ``format`` is WMS/WFS.
    """
    for _, row in dataset_resources.iterrows():
        url = row["url"]
        if "request=getcapabilities" in url.lower() or url.endswith(("wms", "wfs")):
            return row, url
    for _, row in dataset_resources.iterrows():
        if row["format"] in ["ogc:wms", "ogc:wfs", "wms", "wfs"]:
            return row, ""
    return None, None


def dataservice_information(
    dataset_id: str,
    df_dataservices: pd.DataFrame,
    df_resources: pd.DataFrame,
    dataset_categories: list[str] | None = None,
    dataset_org_id: str | None = None,
    certified_organization_ids: set[str] | None = None,
    get: Callable | None = None,
) -> tuple[str | None, str | None, str | None, str | None, str | None]:
    """Get the dataservice information from a dataset_id.

    Returns the following fields:
        - api_title_datagouv
        - endpoint_url_datagouv
        - endpoint_description_datagouv
        - api_web_datagouv
        - contact_point_datagouv

    When several dataservices are linked to the dataset, the most relevant one
    is preferred (the dataset producer, then a certified organization, then an
    HVD category match) — see ``sort_dataservices_by_relevance``. The
    ``hvd`` tag only breaks ties *between* dataservices: it does not make a
    dataservice signal-carrying. A linked dataservice matching none of the
    first three keys is considered no-signal: the dataset's own WMS/WFS
    resources and the generic tabular API are preferred over it, and the best
    ranked no-signal service is only kept as a last resort so the dataset never
    ends up without an API.
    """
    dataservices = df_dataservices.loc[
        df_dataservices["datasets"].str.contains(dataset_id)
    ]
    # The dataset's own WMS/WFS resources are real endpoints, preferred over a
    # no-signal dataservice (see the ranking note above).
    wms_wfs_resource = find_wms_wfs_resource(
        df_resources.loc[df_resources["dataset.id"] == dataset_id]
    )
    # Skip the tabular API for now (it is the generic fallback, see below)
    specific_dataservices = dataservices.loc[dataservices["id"] != API_TABULAIRE_ID]
    if len(specific_dataservices):
        ranked = sort_dataservices_by_relevance(
            specific_dataservices,
            dataset_categories=dataset_categories,
            dataset_org_id=dataset_org_id,
            certified_organization_ids=certified_organization_ids,
        )
        best = ranked.iloc[0]
        best_is_relevant = bool(
            best["_category_match"] or best["_is_producer"] or best["_is_certified_org"]
        )
        has_better_fallback = (
            dataservices["id"] == API_TABULAIRE_ID
        ).any() or wms_wfs_resource[0] is not None
        # Keep the best-ranked service unless it is no-signal and a better
        # fallback (the generic tabular API or a WMS/WFS resource) exists.
        if best_is_relevant or not has_better_fallback:
            contact_point = fetch_contact_point(
                f"https://www.data.gouv.fr/api/1/dataservices/{best['id']}/",
                get=get,
            )
            return (
                best["title"],
                best["base_api_url"],
                best["machine_documentation_url"],
                best["url"],
                contact_point.get("name"),
            )
    # Only no-signal dataservices are linked: prefer the dataset's own WMS/WFS
    # resources (below), then the generic tabular API (further below).
    row, endpoint_description = wms_wfs_resource
    if row is not None and endpoint_description is not None:
        contact_point = fetch_contact_point(
            f"https://www.data.gouv.fr/api/1/datasets/{dataset_id}/",
            get=get,
        )
        return (
            row["title"],
            row["url"],
            endpoint_description,
            row["dataset.url"] + "#/resources/" + row["id"],
            contact_point.get("name"),
        )
    # Fallback on tabular if available
    if len(dataservices):
        tabular = dataservices.loc[dataservices["id"] == API_TABULAIRE_ID].iloc[0]
        contact_point = fetch_contact_point(
            f"https://www.data.gouv.fr/api/1/dataservices/{tabular['id']}/",
            get=get,
        )
        return (
            tabular["title"],
            tabular["base_api_url"],
            tabular["machine_documentation_url"],
            tabular["url"],
            contact_point.get("name"),
        )
    return None, None, None, None, None


@task()
def build_df_for_grist():
    logging.info("Getting datasets")
    df_datasets = pd.read_csv(
        "https://www.data.gouv.fr/datasets.csv?tag=hvd",
        sep=";",
        usecols=[
            "id",
            "url",
            "title",
            "organization",
            "organization_id",
            "resources_count",
            "tags",
            "license",
            "archived",
        ],
    )
    logging.info("Getting resources")
    df_resources = pd.read_csv(
        "https://www.data.gouv.fr/resources.csv?tag=hvd",
        sep=";",
        usecols=["dataset.id", "title", "url", "id", "format", "dataset.url"],
    )
    logging.info("Getting dataservices")
    df_dataservices = pd.read_csv(
        "https://www.data.gouv.fr/dataservices.csv",
        sep=";",
        usecols=[
            "id",
            "datasets",
            "machine_documentation_url",
            "base_api_url",
            "url",
            "title",
            "tags",
            "organization_id",
        ],
    ).dropna(subset="datasets")
    certified_organization_ids = get_certified_organization_ids()
    df_datasets["hvd_category"] = df_datasets["tags"].apply(get_hvd_category_from_tags)
    df_datasets.rename({"license": "license_datagouv"}, axis=1, inplace=True)
    logging.info("Processing...")
    (
        df_datasets["api_title_datagouv"],
        df_datasets["endpoint_url_datagouv"],
        df_datasets["endpoint_description_datagouv"],
        df_datasets["api_web_datagouv"],
        df_datasets["contact_point_datagouv"],
    ) = zip(
        *df_datasets.apply(
            lambda row: dataservice_information(
                row["id"],
                df_dataservices=df_dataservices,
                df_resources=df_resources,
                dataset_categories=get_hvd_categories_from_tags(row["tags"])
                if isinstance(row["tags"], str)
                else [],
                dataset_org_id=row["organization_id"],
                certified_organization_ids=certified_organization_ids,
            ),
            axis=1,
        )
    )
    df_datasets.to_csv(TMP_FOLDER + "fresh_hvd_metadata.csv", index=False, sep=";")


def update_dataset_quality(
    dataset_id: str,
    table: GristTable,
    get: Callable | None = None,
) -> bool:
    """Fetch the data.gouv quality metrics of one dataset and store them in Grist.

    Returns True when the quality was updated, False when the dataset was marked
    unreachable. A persistent outage raises ``DatagouvApiUnreachable`` before
    any quality or availability write for this dataset.
    """
    url = f"https://www.data.gouv.fr/api/1/datasets/{dataset_id}/"
    response = _fetch_hvd_record(get, url, headers={"X-fields": "quality"})
    if not response.ok:
        logging.error(
            "HVD quality for dataset %s: data.gouv API returned HTTP %s (%s)",
            dataset_id,
            response.status_code,
            url,
        )
        table.update_records(
            conditions={"id2": dataset_id},
            new_values={"unreachable": True},
        )
        return False
    try:
        dataset_quality = response.json()["quality"]
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError(
            f"HVD quality for dataset {dataset_id}: unexpected payload from "
            f"{url} (expected JSON with a 'quality' key) — this looks like an "
            "API contract change rather than a transient failure"
        ) from exc
    if not isinstance(dataset_quality, dict):
        raise RuntimeError(
            f"HVD quality for dataset {dataset_id}: 'quality' is not a dict in "
            f"the payload of {url} — this looks like an API contract change "
            "rather than a transient failure"
        )
    table.update_records(
        conditions={"id2": dataset_id},
        new_values={k: v for k, v in dataset_quality.items() if k != "score"}
        | {"unreachable": False},
    )
    return True


def update_all_qualities(
    dataset_ids: pd.Series,
    table: GristTable,
    get: Callable | None = None,
) -> tuple[int, int]:
    """Update the quality metrics of many datasets, aborting if the API is down.

    Returns ``(updated, unreachable)`` counts. A persistent API outage raises
    ``DatagouvApiUnreachable`` before the summary and the Grist export.
    Earlier writes to Grist are not rolled back.
    """
    updated = 0
    unreachable = 0
    for dataset_id in dataset_ids:
        if update_dataset_quality(dataset_id, table, get=get):
            updated += 1
        else:
            unreachable += 1
    logging.info(
        "Quality metrics: updated %d datasets, marked %d unreachable",
        updated,
        unreachable,
    )
    return updated, unreachable


def fetch_removed_dataset_info(
    dataset_id: str,
    get: Callable | None = None,
) -> tuple[str, str] | None:
    """Fetch ``(title, organization name)`` of a dataset no longer listed as HVD.

    Returns None on a non-retryable HTTP error (the dataset may have been
    archived or deleted). A persistent outage raises ``DatagouvApiUnreachable``
    and an unexpected payload raises ``RuntimeError``.
    """
    url = f"https://www.data.gouv.fr/api/1/datasets/{dataset_id}/"
    response = _fetch_hvd_record(
        get, url, headers={"X-fields": "title,organization{name}"}
    )
    if not response.ok:
        logging.warning(
            "HVD dataset %s not reachable on data.gouv: HTTP %s (%s)",
            dataset_id,
            response.status_code,
            url,
        )
        return None
    try:
        payload = response.json()
        return payload["title"], payload["organization"]["name"]
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError(
            f"HVD dataset {dataset_id}: unexpected payload from {url} (expected "
            "JSON with 'title' and 'organization.name') — this looks like an "
            "API contract change rather than a transient failure"
        ) from exc


def update_grist(**context):
    old_hvd_metadata = table.to_dataframe(columns_labels=False)
    if old_hvd_metadata["id2"].nunique() != len(old_hvd_metadata):
        raise ValueError("Grist table has duplicated dataset ids")
    fresh_hvd_metadata = pd.read_csv(
        TMP_FOLDER + "fresh_hvd_metadata.csv", sep=";"
    ).rename(
        # because the "id" column in grist has the identifier "id2"
        {"id": "id2"},
        axis=1,
    )
    fresh_hvd_metadata["hvd_category"] = fresh_hvd_metadata["hvd_category"].apply(
        lambda s: s.split(";")
    )
    if fresh_hvd_metadata["id2"].nunique() != len(fresh_hvd_metadata):
        raise ValueError("New table has duplicated dataset ids")
    removed_hvd = set(old_hvd_metadata["id2"]) - set(fresh_hvd_metadata["id2"])
    columns_to_update = [
        "resources_count",
        "hvd_category",
        "api_title_datagouv",
        "endpoint_url_datagouv",
        "endpoint_description_datagouv",
        "api_web_datagouv",
        "organization",
        "license_datagouv",
        "contact_point_datagouv",
        "archived",
        "tags",
        "title",
    ]
    # updating existing rows
    updates = 0
    for dataset_id in old_hvd_metadata["id2"]:
        if dataset_id in removed_hvd:
            continue
        row_old = old_hvd_metadata.loc[old_hvd_metadata["id2"] == dataset_id].iloc[0]
        row_new = fresh_hvd_metadata.loc[fresh_hvd_metadata["id2"] == dataset_id].iloc[
            0
        ]
        new_values = {}
        for col in columns_to_update:
            if (
                (isinstance(row_new[col], str) and row_new[col])
                or (isinstance(row_new[col], list) and row_new[col])
                or (isinstance(row_new[col], float) and not pd.isna(row_new[col]))
            ) and row_old[col] != row_new[col]:
                logging.info(
                    f"dataset {dataset_id} changing column '{col}': {row_old[col]} for {row_new[col]}"
                )
                new_values[col] = row_new[col]
        if new_values:
            updates += 1
            table.update_records(
                conditions={"id2": dataset_id},
                new_values=new_values,
            )
    logging.info(f"Updated {updates} rows")
    # resetting missing_hvd_tag only for live datasets (non-archived) that have
    # the HVD badge/tag again (archived datasets stay flagged)
    flagged = old_hvd_metadata[old_hvd_metadata["missing_hvd_tag"] == "True"].set_index(
        "id2"
    )
    # "archived" is "False" for live datasets, a timestamp for archived ones
    live = fresh_hvd_metadata[
        fresh_hvd_metadata["archived"].astype(str) == "False"
    ].set_index("id2")
    to_reset = flagged.index.intersection(live.index)

    for dataset_id in sorted(to_reset):
        logging.info(
            f"dataset {dataset_id} has the HVD tag again, resetting missing_hvd_tag"
        )
        # reset to null to match the Grist convention (True or blank, never False)
        table.update_records(
            conditions={"id2": dataset_id},
            new_values={"missing_hvd_tag": None},
        )
    # adding new rows
    new_rows = []
    for dataset_id in set(fresh_hvd_metadata["id2"]) - set(old_hvd_metadata["id2"]):
        new_rows.append(
            fresh_hvd_metadata.loc[
                fresh_hvd_metadata["id2"] == dataset_id,
                ["id2", "url", "title"] + columns_to_update,
            ]
            .iloc[0]
            .to_dict()
        )
    if new_rows:
        logging.info(f"Adding {len(new_rows)} rows")
        table.from_dataframe(
            # url column is a formula so can't insert, but we need it for the ping
            df=pd.DataFrame(new_rows).rename({"id2": "id"}, axis=1).drop("url", axis=1),
            append="lazy",
        )
        context["ti"].xcom_push(
            key="new_rows",
            value=[(r["title"], r["url"], r["organization"]) for r in new_rows],
        )
    if removed_hvd:
        to_send = []
        for hvd_id in removed_hvd:
            info = fetch_removed_dataset_info(hvd_id)
            if info is None:
                table.update_records(
                    conditions={"id2": hvd_id},
                    new_values={"unreachable": True},
                )
                continue
            title, orga_name = info
            to_send.append((hvd_id, title, orga_name))
        if to_send:
            message = (
                "⚠️ @clarisse Les jeux de données suivants ne sont plus identifiés "
                "parmi les JDDs taggés HVD (perte de tag, archivage ou suppression) :\n\n"
            )
            for _id, title, orga in to_send:
                message += (
                    f"\n- [{title}](https://www.data.gouv.fr/datasets/{_id}/)"
                    f" de l'organisation {orga}"
                )
                table.update_records(
                    conditions={"id2": _id},
                    new_values={"missing_hvd_tag": True},
                )
            send_message(message, TCHAP_ROOM_MODERATION_NOUVEAUTES)

    # updating quality metrics
    logging.info("Updating datasets quality metrics columns")
    df = table.to_dataframe(columns_labels=False, usecols=["id2"])
    update_all_qualities(df["id2"], table)
    file_name = "grist_hvd.csv"
    table.to_dataframe().to_csv(TMP_FOLDER + file_name, sep=";", index=False)
    S3Client(bucket=S3_BUCKET_DATA_PIPELINE_OPEN).send_file(
        File(
            source_path=TMP_FOLDER,
            source_name=file_name,
            dest_path="hvd/",
            dest_name=f"{datetime.today().strftime('%Y-%m')}_" + file_name,
        ),
        ignore_airflow_env=True,
        burn_after_sending=True,
        is_public=True,
    )
    return len(new_rows)


@task()
def publish_grist(**context):
    new_rows = context["ti"].xcom_pull(key="new_rows", task_ids="update_grist")
    message = (
        f"#### {len(new_rows)} nouvelles lignes dans [la table Grist HVD]"
        "(https://grist.numerique.gouv.fr/o/datagouv/eJxok2H2va3E/suivi-des-ouvertures-CITP-et-HVD/p/4)\n"
    )
    for title, url, orga in new_rows:
        message += f"\n- [{title}]({url}) de l'organisation {orga}"
    send_message(message, TCHAP_ROOM_MODERATION_NOUVEAUTES)
