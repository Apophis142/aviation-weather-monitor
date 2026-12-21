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
