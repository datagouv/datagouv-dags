import json
import logging

import pandas as pd
import requests

from datagouv_dags.config import (
    GRIST_API_URL,
    SECRET_GRIST_API_KEY,
)
from datagouv_dags.utils.pace import Pace
from datagouv_dags.utils.retry import (
    TRANSIENT_STATUS_CODES,
    TransientHTTPError,
    is_retryable_transient,
    retry_on,
)

GRIST_UI_URL = GRIST_API_URL.replace("api", "o/datagouv")
headers = {
    "Authorization": "Bearer " + SECRET_GRIST_API_KEY,
    "Content-Type": "application/json",
    "Accept": "application/json",
    "User-Agent": "datagouv-dags (data.gouv.fr pipelines)",
}

# grist.numerique.gouv.fr sits behind an Incapsula WAF (issue #854): a burst
# from a datacenter IP gets a 403 challenge page. Requests are paced (min
# interval) and retried on transient statuses (408/429/5xx) and WAF 403s.
GRIST_REQUEST_MIN_INTERVAL = 1.0  # seconds between two Grist API calls
_WAF_403_MARKERS = (
    "_Incapsula_Resource",
    "Incapsula incident ID",
    "Request unsuccessful",
)


def _is_incapsula_waf_blocked(response: requests.Response) -> bool:
    return response.status_code == 403 and any(
        marker in response.text for marker in _WAF_403_MARKERS
    )


def _is_retryable_status_or_waf(response: requests.Response) -> bool:
    return response.status_code in TRANSIENT_STATUS_CODES or _is_incapsula_waf_blocked(
        response
    )


def _build_request(
    session: requests.Session,
    pace: Pace,
    *,
    attempts: int | None = None,
    wait=None,
):
    """Return a `(method, url, **kwargs) -> Response` callable: paced, then retried.

    Retries on requests transport errors and on Grist retryable responses
    (transient statuses and Incapsula WAF 403s, issue #854) via
    :func:`retry_on` — same pattern as ``datagouv_pagination``.
    """
    retry_kwargs = {}
    if attempts is not None:
        retry_kwargs["attempts"] = attempts
    if wait is not None:
        retry_kwargs["wait"] = wait

    @retry_on(is_retryable_transient, **retry_kwargs)
    def retry_request(method: str, url: str, **kwargs) -> requests.Response:
        response = session.request(method, url, **kwargs)
        if _is_retryable_status_or_waf(response):
            raise TransientHTTPError(response)
        return response

    def request(method: str, url: str, **kwargs) -> requests.Response:
        pace.wait()
        return retry_request(method, url, **kwargs)

    return request


_grist_session = requests.Session()
_grist_session.headers.update(headers)
_grist_request = _build_request(
    _grist_session, Pace(min_interval=GRIST_REQUEST_MIN_INTERVAL)
)


def handle_grist_error(response: requests.Response) -> None:
    try:
        response.raise_for_status()
    except Exception as exc:
        logging.error(response.status_code)
        logging.error(response.text)
        detail = ""
        try:
            payload = response.json()
            if isinstance(payload, dict):
                detail = payload.get("error", "")
        except ValueError:
            detail = response.text[:200] if response.text else "no response body"
        raise Exception(f"Grist error ({response.status_code}): '{detail}'") from exc


class GristTable:
    def __init__(self, doc_id: str, table_id: str):
        self.doc_id = doc_id
        self.table_id = table_id
        self.base_url = GRIST_API_URL + f"docs/{doc_id}/tables/{table_id}"

    def delete_rows(self, ids: list[int] | None = None) -> None:
        """Empty some (if specified) or all rows of the table. Doesn't touch the columns."""
        if ids is None:
            records = _grist_request(
                "get",
                f"{self.base_url}/records",
            ).json()["records"]
        r = _grist_request(
            "post",
            f"{self.base_url}/data/delete",
            json=ids or [r["id"] for r in records],
        )
        handle_grist_error(r)

    def delete_and_recreate_columns(self, new_columns: list | dict) -> dict[str, str]:
        """Delete and recreate columns in the table.

        Intended to be used when the table is empty to prevent unwanted behaviour
        'new_columns' can be a list or a dict:
            - list: ids and labels are set to the same values
            - dict: the exact grist pattern is expected (see how it's constructed for the list case)
        """
        current_columns = _grist_request(
            "get",
            f"{self.base_url}/columns",
        ).json()["columns"]
        ids = [c["id"] for c in current_columns]
        for i in ids:
            r = _grist_request(
                "delete",
                f"{self.base_url}/columns/{i}",
            )
            handle_grist_error(r)
        if isinstance(new_columns, list):
            _columns = {
                "columns": [
                    {
                        "id": col,
                        "fields": {"label": col},
                    }
                    for col in new_columns
                ]
            }
        elif isinstance(new_columns, dict):
            _columns = new_columns
        else:
            raise ValueError("'new_columns' should be a list or dict")
        r = _grist_request(
            "post",
            f"{self.base_url}/columns",
            json=_columns,
        )
        handle_grist_error(r)
        return {label: k["id"] for label, k in zip(new_columns, r.json()["columns"])}

    @staticmethod
    def chunkify(df: pd.DataFrame, chunk_size: int = 100):
        start = 0
        length = df.shape[0]
        if length <= chunk_size:
            yield df
            return
        while start + chunk_size <= length:
            yield df[start : chunk_size + start]
            start = start + chunk_size
        if start < length:
            yield df[start:]

    @staticmethod
    def recordify(
        df: pd.DataFrame, returned_columns: dict | None
    ) -> dict[str, list[dict]]:
        """Rename columns (if ids have been changed by grist) and wraps the content as expected."""
        if returned_columns:
            df = df.rename(returned_columns, axis=1)
        records = json.loads(df.to_json(orient="records"))
        return {"records": [{"fields": r} for r in records]}

    def get_columns_mapping(self, id_to_label: bool) -> dict[str, str]:
        # some column ids are not accepted by grist (e.g 'id'), so we get the new ids
        # to potentially replace them so that the upload doesn't crash
        r = _grist_request(
            "get",
            f"{self.base_url}/columns",
        )
        handle_grist_error(r)
        if id_to_label:
            return {c["id"]: c["fields"]["label"] for c in r.json()["columns"]}
        else:
            return {c["fields"]["label"]: c["id"] for c in r.json()["columns"]}

    def _handle_and_return_columns(self, df: pd.DataFrame, append: bool | str) -> dict:
        """Handle cases where the df has more/less columns than the table.

        - more: add missing columns (empty) for the records to be uploaded
        - less: grist handles it (but adds default values to rows)
        """
        returned_columns = self.get_columns_mapping(id_to_label=False)
        if append == "exact" and sorted(list(returned_columns.keys())) != sorted(
            df.columns.to_list()
        ):
            raise ValueError(
                "Columns of the existing table don't match with sent data:\n"
                f"- existing: {sorted(list(returned_columns.keys()))}\n"
                f"- sent: {sorted(df.columns.to_list())}"
            )
        elif append == "lazy":
            columns_to_add = [c for c in df.columns if c not in returned_columns.keys()]
            if columns_to_add:
                logging.info(f"Adding missing columns: {columns_to_add}")
                columns_payload = {
                    "columns": [
                        {
                            "id": col,
                            "fields": {"label": col},
                        }
                        for col in columns_to_add
                    ]
                }
                r = _grist_request(
                    "post",
                    f"{self.base_url}/columns",
                    json=columns_payload,
                )
                handle_grist_error(r)
            # re-getting the columns post potential update
            returned_columns = self.get_columns_mapping(id_to_label=False)
        return returned_columns

    def from_dataframe(
        self, df: pd.DataFrame, append: bool | str = False, chunk_size: int = 100
    ) -> list:
        """Upload a pd.DataFrame to a grist table (in chunks to avoid 413 errors).

        If the table(_id) already exists:
            - if append:
                > append=='lazy': append records at the end of the table, add new columns if needed
                > append=='exact': append only if columns match
            - else: replace it entirely
        Otherwise create it
        """
        assert append in {False, "lazy", "exact"}
        tables = _grist_request(
            "get",
            GRIST_API_URL + f"docs/{self.doc_id}/tables/",
        )
        handle_grist_error(tables)
        tables = [t["id"] for t in tables.json()["tables"]]
        returned_columns = None
        if self.table_id not in tables:
            logging.info(
                f"Creating table '{GRIST_UI_URL}{self.doc_id}/tables/{self.table_id}' in grist"
            )
            table = {
                "tables": [
                    {
                        "id": self.table_id,
                        "columns": [
                            {
                                "id": col,
                                "fields": {"label": col},
                            }
                            for col in df.columns
                        ],
                    }
                ]
            }
            # create the table
            r = _grist_request(
                "post",
                GRIST_API_URL + f"docs/{self.doc_id}/tables",
                json=table,
            )
            handle_grist_error(r)
            returned_columns = self._handle_and_return_columns(df, append)
        else:
            if append:
                logging.info(
                    f"Appending records to '{GRIST_UI_URL}{self.doc_id}/tables/{self.table_id}' in grist"
                )
                returned_columns = self._handle_and_return_columns(df, append)
            else:
                logging.info(
                    f"Erasing and refilling '{GRIST_UI_URL}{self.doc_id}/tables/{self.table_id}' in grist"
                )
                self.delete_rows()
                # some column ids are not accepted by grist (e.g 'id'), so we get the new ids
                # to potentially replace them so that the upload doesn't crash
                returned_columns = self.delete_and_recreate_columns(
                    df.columns.to_list()
                )
        # fill it up
        res = []
        for idx, chunk in enumerate(self.chunkify(df, chunk_size)):
            logging.info(f"Sending chunk n° {idx}")
            r = _grist_request(
                "post",
                f"{self.base_url}/records",
                json=self.recordify(chunk, returned_columns),
            )
            handle_grist_error(r)
            res += r.json()["records"]
        return res

    def to_dataframe(
        self,
        columns_labels: bool = True,
        usecols: list[str] | None = None,
    ) -> pd.DataFrame:
        """Get a grist table as a pd.Dataframe. You may choose if you want the columns' labels or ids.

        Fill in usecols with the list of the columns you want to keep (using their ids).
        """
        r = _grist_request(
            "get",
            f"{self.base_url}/records",
        )
        handle_grist_error(r)
        df = pd.DataFrame([k["fields"] for k in r.json()["records"]])
        if usecols:
            df = df[usecols]
        if not columns_labels:
            return df
        column_mapping = self.get_columns_mapping(id_to_label=True)
        return df.rename(column_mapping, axis=1)

    def update_records(
        self,
        conditions: dict,
        new_values: dict,
        query_params: dict = {"onmany": "all", "noadd": False},
    ) -> None:
        # conditions should look like {"col1": "val1", "col2": "val2", ...}, values will be updated where
        # col1==val1 & col2==val2 & ...
        # new_values should look like {"col": "new_value", ...}, we update the values of the specified columns
        # see https://support.getgrist.com/api/#tag/records/operation/replaceRecords for query parameters
        # keys must be ids, not labels
        url_params = "&".join(f"{k}={v}" for k, v in query_params.items())
        r = _grist_request(
            "put",
            f"{self.base_url}/records?{url_params}",
            json={
                "records": [
                    {
                        "require": conditions,
                        "fields": new_values,
                    },
                ],
            },
        )
        handle_grist_error(r)


def get_unique_values_from_multiple_choice_column(column: pd.Series) -> set:
    # multiple choice columns look like ["L", "val1", "val2", ...]
    # this returns all unique single possible values
    # NB: make sure the column is properly cast upstream (no NaN for instance)
    return set([value for cell in column if cell for value in cell if value != "L"])
