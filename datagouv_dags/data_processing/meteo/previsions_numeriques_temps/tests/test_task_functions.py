"""Tests for the Météo-France availability probe and its request timeout.

The meteo_pnt DAG streams files straight from Météo-France into S3. Without a
timeout on those requests a stalled server (connection opened, body never
finished) freezes the task for hours: nothing raises, so no retry triggers and
the run lingers until ``dagrun_timeout``.
"""

from unittest.mock import MagicMock

import pytest

from datagouv_dags.data_processing.meteo.previsions_numeriques_temps import (
    task_functions,
)


def test_is_file_available_returns_false_on_404():
    meteo_client = MagicMock()
    meteo_client.get.return_value.status_code = 404

    assert (
        task_functions.is_file_available("https://mf.example/x", meteo_client) is False
    )


def test_is_file_available_returns_true_on_200():
    meteo_client = MagicMock()
    meteo_client.get.return_value.status_code = 200

    assert (
        task_functions.is_file_available("https://mf.example/x", meteo_client) is True
    )


def test_is_file_available_raises_on_other_status():
    meteo_client = MagicMock()
    meteo_client.get.return_value.status_code = 500
    meteo_client.get.return_value.raise_for_status.side_effect = Exception("500")

    with pytest.raises(Exception):
        task_functions.is_file_available("https://mf.example/x", meteo_client)


def test_is_file_available_requests_with_timeout():
    """The Range HEAD-like probe must not be able to hang either."""
    meteo_client = MagicMock()
    meteo_client.get.return_value.status_code = 200

    task_functions.is_file_available("https://mf.example/x", meteo_client)

    meteo_client.get.assert_called_once_with(
        "https://mf.example/x",
        headers={"Range": "bytes=1024-2047"},
        timeout=(30, 300),
    )
