"""The ``phenomenons_cs_amer_vw`` script — the Americas twin (minus US/CA/GL)."""

from views.phenomenons_cs_amer_vw import COUNTRY_CODES


def test_whitelist_covers_the_five_m49_codes_missed_by_the_first_audit():
    # BM/KY had no records yet; SV (8 rows) and GS (3 rows) were uncovered.
    assert set(COUNTRY_CODES) >= {"BM", "BV", "GS", "KY", "SV"}


def test_whitelist_excludes_us_canada_greenland_and_unknown():
    assert not {"US", "CA", "GL", "ZZ"} & set(COUNTRY_CODES)


def test_whitelist_has_fifty_four_codes_without_greenland():
    assert len(COUNTRY_CODES) == 54
    assert "GL" not in COUNTRY_CODES
