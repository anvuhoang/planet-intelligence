from biodiversity_lakehouse.ingestion.base import IngestionSource
from biodiversity_lakehouse.ingestion.gbif import GbifIngestionSource
from biodiversity_lakehouse.ingestion.iucn import (
    IucnIngestionSource,
    extract_binomial,
    parse_iucn_files,
)


def test_sources_satisfy_shared_ingestion_protocol():
    assert isinstance(GbifIngestionSource(), IngestionSource)
    assert isinstance(IucnIngestionSource(), IngestionSource)


def test_extract_binomial_strips_authorship_and_infraspecific_ranks():
    assert extract_binomial("Nomascus leucogenys (Ogilby, 1840)") == "Nomascus leucogenys"
    assert extract_binomial("Albigarrdia boeckleriana ssp. transiens") == "Albigarrdia boeckleriana"
    assert extract_binomial("PLANTAE") is None


def test_parse_iucn_files_resolves_accepted_and_synonyms(tmp_path):
    (tmp_path / "distribution.txt").write_text(
        "100\t\tGlobal\tsrc\t\tCritically Endangered\tPresent\n"
        "200\t\tGlobal\tsrc\t\tleast concern\tPresent\n",
        encoding="utf-8",
    )
    (tmp_path / "taxon.txt").write_text(
        "100\tNomascus leucogenys (Ogilby, 1840)\tANIMALIA\t\t\t\tHYLOBATIDAE\t"
        "Nomascus\tleucogenys\tauth\tspecies\t\taccepted\t100\tcit\tref\n"
        "100_1\tHylobates leucogenys Ogilby, 1840\tANIMALIA\t\t\t\t\t"
        "\t\tauth\t\t\tsynonym\t100\tcit\tref\n"
        "200\tPycnonotus jocosus (Linnaeus, 1758)\tANIMALIA\t\t\t\tPYCNONOTIDAE\t"
        "Pycnonotus\tjocosus\tauth\tspecies\t\taccepted\t200\tcit\tref\n",
        encoding="utf-8",
    )

    bronze_rows, silver_rows = parse_iucn_files(tmp_path)
    assert len(bronze_rows) == 3

    by_lookup = {r[0]: r for r in silver_rows}
    assert by_lookup["Nomascus leucogenys"] == (
        "Nomascus leucogenys",
        "Nomascus leucogenys",
        "accepted",
        "100",
        "CR",
        "Critically Endangered",
        True,
    )
    assert by_lookup["Hylobates leucogenys"] == (
        "Hylobates leucogenys",
        "Nomascus leucogenys",
        "synonym",
        "100",
        "CR",
        "Critically Endangered",
        True,
    )
    assert by_lookup["Pycnonotus jocosus"][4:] == ("LC", "Least Concern", False)
