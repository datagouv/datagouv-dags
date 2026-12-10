from unittest.mock import MagicMock

import pytest

from datagouv_dags.data_processing.meteo.ftp_processing.task_functions import (
    build_file_id,
    build_resource,
)

POSTES_GLOBAL_PATH = "BASE/INFOS_POSTES"
COMP_GLOBAL_PATH = "BASE/INFOS_POSTES_COMP"


@pytest.mark.parametrize(
    "file_name,expected_id",
    [
        # plain commune: unchanged behaviour
        (
            "01010001_01_ANGLEFORT.pdf",
            "Departement_01_station_01010001_commune_ANGLEFORT",
        ),
        # commune with an underscore (the reported case, #954)
        (
            "20107001_20_CAP_CORSE.pdf",
            "Departement_20_station_20107001_commune_CAP_CORSE",
        ),
        # commune with several underscores
        (
            "25121003_25_BOIS_D_AMONT_CHALET-GAILLARD.pdf",
            "Departement_25_station_25121003_commune_BOIS_D_AMONT_CHALET-GAILLARD",
        ),
        # commune with a dot (defensive: never observed, but the pattern tolerates it)
        (
            "01010001_01_ST.LOUIS.pdf",
            "Departement_01_station_01010001_commune_ST.LOUIS",
        ),
        # overseas departments (3-digit code)
        (
            "97129015_971_STE-ROSE_VIARD.pdf",
            "Departement_971_station_97129015_commune_STE-ROSE_VIARD",
        ),
    ],
)
def test_build_file_id_matches_infos_postes(file_name, expected_id):
    assert build_file_id(file_name, POSTES_GLOBAL_PATH) == expected_id


@pytest.mark.parametrize(
    "wrong_file",
    [
        "01010001_01_ANGLEFORT.pdf.txt",  # only *.pdf is accepted, anchored at end
        "01010001_01_ANGLEFORT.csv",
        "01010001_01_ANGLEFORTPdf",  # case-sensitive extension
        "01010001_01",  # no extension at all
        "ANGLEFORT.pdf",  # missing ID/DEP pairs
    ],
)
def test_build_file_id_rejects_non_pdf(wrong_file):
    assert build_file_id(wrong_file, POSTES_GLOBAL_PATH) == wrong_file


def test_build_file_id_comp_uses_same_pattern():
    file_name = "01012001_01_ANGLEFORT.pdf"
    comp_id = build_file_id(file_name, COMP_GLOBAL_PATH)
    postes_id = build_file_id(file_name, POSTES_GLOBAL_PATH)
    assert comp_id == postes_id
    assert comp_id.startswith("Departement_01_station_01012001_commune_ANGLEFORT")


def test_build_resource_title_uses_pattern():
    _, _, resource_name, description, _, is_doc = build_resource(
        "BASE/INFOS_POSTES/20/20107001_20_CAP_CORSE.pdf",
        "data/synchro_ftp/",
        MagicMock(),
    )
    assert resource_name == (
        "Departement_20_station_20107001_commune_CAP_CORSE"
    )
    assert description == (
        "Fiche d'informations sur la station 20107001, commune de CAP_CORSE"
    )
    assert not is_doc


@pytest.mark.parametrize(
    "file_path,expected_name,expected_description",
    [
        # plain commune
        (
            "BASE/INFOS_POSTES/01/01010001_01_ANGLEFORT.pdf",
            "Departement_01_station_01010001_commune_ANGLEFORT",
            "Fiche d'informations sur la station 01010001, commune de ANGLEFORT",
        ),
        # commune with underscores (the reported case, #954)
        (
            "BASE/INFOS_POSTES/20/20107001_20_CAP_CORSE.pdf",
            "Departement_20_station_20107001_commune_CAP_CORSE",
            "Fiche d'informations sur la station 20107001, commune de CAP_CORSE",
        ),
        # commune with hyphens
        (
            "BASE/INFOS_POSTES/34/34028003_34_LA-TOUR-SUR-ORB.pdf",
            "Departement_34_station_34028003_commune_LA-TOUR-SUR-ORB",
            "Fiche d'informations sur la station 34028003, commune de LA-TOUR-SUR-ORB",
        ),
        # commune with an apostrophe (real station)
        (
            "BASE/INFOS_POSTES/71/71491001_71_L'HOPITAL-LE-MERCIER.pdf",
            "Departement_71_station_71491001_commune_L'HOPITAL-LE-MERCIER",
            "Fiche d'informations sur la station 71491001, commune de L'HOPITAL-LE-MERCIER",
        ),
        # commune with trailing digits (Paris arrondissements)
        (
            "BASE/INFOS_POSTES/75/75106001_75_PARIS-6E.pdf",
            "Departement_75_station_75106001_commune_PARIS-6E",
            "Fiche d'informations sur la station 75106001, commune de PARIS-6E",
        ),
        # commune mixing underscores and hyphens
        (
            "BASE/INFOS_POSTES/25/25121003_25_BOIS_D_AMONT_CHALET-GAILLARD.pdf",
            "Departement_25_station_25121003_commune_BOIS_D_AMONT_CHALET-GAILLARD",
            "Fiche d'informations sur la station 25121003, commune de "
            "BOIS_D_AMONT_CHALET-GAILLARD",
        ),
        # commune with a dot (defensive: never observed, but the pattern tolerates it)
        (
            "BASE/INFOS_POSTES/01/01010001_01_ST.LOUIS.pdf",
            "Departement_01_station_01010001_commune_ST.LOUIS",
            "Fiche d'informations sur la station 01010001, commune de ST.LOUIS",
        ),
        # overseas departments (3-digit code)
        (
            "BASE/INFOS_POSTES/971/97129015_971_STE-ROSE_VIARD.pdf",
            "Departement_971_station_97129015_commune_STE-ROSE_VIARD",
            "Fiche d'informations sur la station 97129015, commune de STE-ROSE_VIARD",
        ),
    ],
)
def test_build_resource_title_and_description_varied_communes(
    file_path, expected_name, expected_description
):
    _, _, resource_name, description, _, is_doc = build_resource(
        file_path,
        "data/synchro_ftp/",
        MagicMock(),
    )
    assert resource_name == expected_name
    assert description == expected_description
    assert not is_doc
