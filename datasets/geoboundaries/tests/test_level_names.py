import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import level_names  # noqa: E402


def item(iso, level, canonical, count, country="Testland"):
    return {"boundaryISO": iso, "boundaryType": level, "boundaryCanonical": canonical,
            "admUnitCount": str(count), "boundaryName": country}


@pytest.fixture
def tables():
    return level_names.Tables(
        crosswalk={"Provinces": "Province", "wuleswali": "District", "Communes": "Commune"},
        overrides={("TST", "ADM3"): {"name": "Ward", "unit_count": "40", "source": "https://example.org/wards"}},
        flags={("FLG", "ADM2"): {"flag": "Copy of ADM1.", "unit_count": "5", "source": "https://example.org/flag"},
               ("CLR", "ADM2"): {"flag": "", "unit_count": "5", "source": ""}},
    )


def names(result):
    return {key: row["name"] for key, row in result.rows.items()}


def test_names_each_level(tables):
    result = level_names.build([
        item("TST", "ADM0", "Republic of Testland", 1),
        item("TST", "ADM1", "Provinces", 5),
        item("TST", "ADM2", "wuleswali", 20),
        item("TST", "ADM3", "", 40),
    ], tables, label="gb test")
    assert names(result) == {("TST", "ADM0"): "Country", ("TST", "ADM1"): "Province",
                             ("TST", "ADM2"): "District", ("TST", "ADM3"): "Ward"}
    assert result.rows[("TST", "ADM1")]["source"] == "gb test"
    assert result.rows[("TST", "ADM3")]["source"] == "https://example.org/wards"
    assert not result.unmapped and not result.recount


def test_blank_and_placeholder_canonicals_get_no_name(tables):
    result = level_names.build([item("TST", "ADM1", "", 5), item("TST", "ADM2", "gbOpen", 9)], tables)
    assert result.rows[("TST", "ADM1")]["status"] == "no name"
    assert result.rows[("TST", "ADM2")]["name"] == ""


def test_country_name_is_not_a_level_name(tables):
    result = level_names.build([
        item("TST", "ADM0", "the Republic of Testland", 1),
        item("TST", "ADM1", "Republic of Testland", 5),
        item("TST", "ADM2", "Testland", 9),
    ], tables)
    assert result.rows[("TST", "ADM1")]["status"] == "country name"
    assert result.rows[("TST", "ADM2")]["status"] == "country name"
    assert result.rows[("TST", "ADM1")]["name"] == ""


def test_level_word_at_adm0_is_not_taken_as_the_country_name(tables):
    # geoBoundaries sometimes puts a level word in ADM0's canonical; ADM2 must still be named
    result = level_names.build([item("DOM", "ADM0", "Communes", 1), item("DOM", "ADM2", "Communes", 150)], tables)
    assert result.rows[("DOM", "ADM2")]["name"] == "Commune"


def test_unknown_canonical_is_reported(tables):
    result = level_names.build([item("TST", "ADM1", "Wilayas", 5)], tables)
    assert result.unmapped == {"Wilayas": ["TST ADM1"]}
    assert result.rows[("TST", "ADM1")]["status"] == "unmapped"


def test_changed_unit_count_is_reported(tables):
    result = level_names.build([item("TST", "ADM3", "", 41)], tables)
    assert result.rows[("TST", "ADM3")]["name"] == "Ward"
    assert result.recount == ["TST ADM3: 40 units in overrides.csv, 41 now"]


def test_flags_manual_automatic_and_cleared(tables):
    result = level_names.build([
        item("FLG", "ADM1", "Provinces", 5), item("FLG", "ADM2", "Provinces", 5),
        item("AUT", "ADM1", "Provinces", 9), item("AUT", "ADM2", "Communes", 9),
        item("CLR", "ADM1", "Provinces", 5), item("CLR", "ADM2", "Communes", 5),
    ], tables)
    assert result.rows[("FLG", "ADM2")]["flag"] == "Copy of ADM1."
    assert result.rows[("AUT", "ADM2")]["flag"].startswith("Possible duplicate")
    assert "unconfirmed" in result.rows[("AUT", "ADM2")]["flag_source"]
    assert result.rows[("CLR", "ADM2")]["flag"] == ""


def test_shipped_tables_load_and_cover_known_cases():
    tables = level_names.load_tables()
    assert tables.crosswalk["wuleswali"] == "District"
    assert tables.overrides[("CHN", "ADM2")]["name"] == "Prefecture"
    assert all(r["source"] for r in tables.overrides.values())
    assert all(r["source"] for r in tables.flags.values() if r["flag"])
