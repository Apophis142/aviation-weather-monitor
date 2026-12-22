import pytest

from src.pirep_grammar import analyze_remarks, parse_remarks


def test_separate_levels():
    text = "DURD RY 05 MOD RA/ TRACE ICE ALL THROUGH DECENT"
    report = parse_remarks(text)
    assert report["runways"] == ["05"]
    assert [(e["hazard"], e["levels"]) for e in report["events"]] == [
        ("precipitation", ["moderate"]),
        ("icing", ["trace"]),
    ]
    assert analyze_remarks(text) == dict(
        hazards=["precipitation", "icing"], severity="unknown", flight_phase="descent"
    )


def test_range_and_frequency():
    (event,) = parse_remarks("OCNL LGT-MOD CHOP")["events"]
    assert event == dict(
        hazard="turbulence", levels=["light", "moderate"], frequency="occasional", status="observed"
    )


def test_negation_scope():
    text = "NIL ICE/TURB AND LGT RA. POSSIBLE ICING"
    assert [e["status"] for e in parse_remarks(text)["events"]] == [
        "negated",
        "negated",
        "observed",
        "possible",
    ]
    assert analyze_remarks(text)["hazards"] == ["precipitation"]


@pytest.mark.parametrize(
    "text",
    [
        "NEG LLWS",
        "LLWS NEG",
        "NO OTHER TB",
        "LLWS ADVISORIES IN EFFECT",
        "ICING NOT REPORTED",
        "APCH LGT IN SIGHT",
        "RWY IN SIGHT 1SM",
        "VIS 5SM",
        "VIS 5 NM",
        "VIS 1/0SM",
        "VIS",
        None,
    ],
)
def test_no_observed_hazard(text):
    assert analyze_remarks(text)["hazards"] == []


@pytest.mark.parametrize("text", ["VIS 1 1/2SM", "FV02SM", "VIS 4 NM", "VIS 1/4", "FG"])
def test_visibility(text):
    assert analyze_remarks(text)["hazards"] == ["low_visibility"]


def test_recover_after_unknown_fragment():
    text = "zfw MOD ?? -shra durd on short final rwy22l"
    assert parse_remarks(text)["runways"] == ["22L"]
    assert analyze_remarks(text) == dict(
        hazards=["precipitation"], severity="light", flight_phase="approach"
    )


def test_conflicting_phases():
    assert analyze_remarks("OCNL CHOP DURC SMOOTH DURD")["flight_phase"] == "unknown"


def test_adjacent_negations_stop_at_punctuation():
    assert analyze_remarks("NEG BR FG. RAIN")["hazards"] == ["precipitation"]


def test_postposed_level():
    assert analyze_remarks("TURB OCNL SEV")["severity"] == "severe"
    first, second = parse_remarks("TURB OCNL LGT ICE")["events"]
    assert first["levels"] == []
    assert second["levels"] == ["light"]


def test_two_occurrences_keep_different_statuses():
    result = parse_remarks("NEG ICE. LGT ICE DURD")
    assert [event["status"] for event in result["events"]] == ["negated", "observed"]


def test_runway_suffix_and_lights():
    report = parse_remarks("ON APCH LGT TURB RY 5L RWY 17 R")
    assert report["runways"] == ["05L", "17R"]
    assert report["events"][0]["levels"] == []


@pytest.mark.parametrize("text", ["VIS 9 KM", "VIS 500 FT", "VIS 4-6SM"])
def test_visibility_not_assumed_from_unsupported_or_high_values(text):
    assert analyze_remarks(text)["hazards"] == []


def test_visibility_in_km():
    assert analyze_remarks("VIS 6KM")["hazards"] == ["low_visibility"]


@pytest.mark.parametrize(
    "text,hazards,severity",
    [
        ("OCNL LTGICCG", ["other"], "unknown"),
        ("FRQ LTGCA", ["other"], "unknown"),
        ("NMRS TS S MOV E", ["other"], "unknown"),
        ("TORNADO W MOV E", ["other"], "unknown"),
        ("MOD CAT ABV 290", ["turbulence"], "moderate"),
        ("MOD-SEV CAT 350", ["turbulence"], "unknown"),
        ("CAT II ILS", [], "unknown"),
        ("MDT MIXED ICING", ["icing"], "moderate"),
        ("TRACE IC BTN 060 AND 080", ["icing"], "unknown"),
        ("IC", [], "unknown"),
        ("LGT ICE PELLETS", ["precipitation"], "light"),
        ("MODERATE RAIN SMOOTH", ["precipitation"], "moderate"),
        ("-TSRA", ["precipitation", "other"], "light"),
        ("NO SIGNS OF TSRA", [], "unknown"),
        ("NEG TB & ICE. VIRGA", ["precipitation"], "unknown"),
        ("TB SMTH. UDDF", ["other"], "unknown"),
        ("COR ALT AND TURB. LGT BUMPS", ["turbulence"], "light"),
        ("COR LLWS -15KT", ["wind_shear"], "unknown"),
        ("RWY COVERED IN SNOW. -SN", ["precipitation"], "light"),
        ("BA POOR ICE", [], "unknown"),
        ("LLWAS WARNING WSHFT", [], "unknown"),
        ("WIND SHEAR WARNING", [], "unknown"),
        ("BORDERLINE MOD TURB", ["turbulence"], "unknown"),
        ("NOT ASSOCIATED WITH PRECIP", [], "unknown"),
    ],
)
def test_weather_context(text, hazards, severity):
    result = analyze_remarks(text)
    assert result["hazards"] == hazards
    assert result["severity"] == severity


@pytest.mark.parametrize(
    "text,phase",
    [
        ("TKOF RWY 12", "takeoff"),
        ("RY 12L DEP", "takeoff"),
        ("ON DEPARTURE END RWY 12", "unknown"),
        ("ON DEPARTURE DURC", "climb"),
        ("DURD LDG RWY 12", "landing"),
        ("LANDING RWY 12 ON FINAL", "approach"),
        ("DURD FAP RY 12", "approach"),
        ("FA RWY 12", "approach"),
        ("DURD APCH RWY 12", "approach"),
        ("APCH END RWY 12", "unknown"),
        ("APPROACH LIGHTS", "unknown"),
        ("DURC ON FINAL", "unknown"),
        ("CLB AND DSCNT", "unknown"),
    ],
)
def test_phase_context(text, phase):
    assert analyze_remarks(text)["flight_phase"] == phase


@pytest.mark.parametrize(
    "text", ["VIS <5SM", "FV02V06SM", "4 MILES VISIBILITY", "LWR VSBY", "1/2NM VIS"]
)
def test_explicit_reduced_visibility(text):
    assert analyze_remarks(text)["hazards"] == ["low_visibility"]


@pytest.mark.parametrize(
    "text", ["5 MILES VIS", "VIS 5V7", "NO VISIBILITY RESTRICTIONS", "GOOD VIS NIL ICE"]
)
def test_visibility_exclusions(text):
    assert not analyze_remarks(text)["hazards"]


def test_phase_and_location_boundaries():
    assert analyze_remarks("150 DEP CONTROL")["flight_phase"] == "unknown"
    assert analyze_remarks("ON APCH END RWY 07")["flight_phase"] == "unknown"
    assert analyze_remarks("RCA FL340")["flight_phase"] == "cruise"
    assert analyze_remarks("FL340")["flight_phase"] == "unknown"


def test_surface_accumulation_and_visibility():
    assert analyze_remarks("BA POOR 1/8IN DRY SN")["hazards"] == []
    assert analyze_remarks("IN DRY SNOW SHOWERS")["hazards"] == ["precipitation"]
    assert analyze_remarks("ZERO VISIBILITY")["hazards"] == ["low_visibility"]
