import pytest

from datagouv_dags.utils.datagouv import is_valid_dataset_id


def test_is_valid_dataset_id_accepts_lowercase_hex_objectid():
    assert is_valid_dataset_id("5c4ae55a634f4117716d5656")


@pytest.mark.parametrize(
    "id_",
    [
        "",  # empty
        " ",
        "5C4AE55A634F4117716D5656",  # uppercase hex
        "5c4ae55a634f4117716d565" * 8,  # oversized
        "a\tb",  # control character
        "new\nline",  # newline
        "../evil/path",  # path traversal
        "64b7e4bbbf61fb586ac586e7df10666a6bcfd7e2",  # 40-hex uuid-ish
        "demandes-de-valeurs-foncieres",  # slug, not an id
        "5c4ae55a-634f-4117-716d-5656",  # hyphenated hex
    ],
)
def test_is_valid_dataset_id_rejects_non_objectid(id_):
    assert not is_valid_dataset_id(id_)
