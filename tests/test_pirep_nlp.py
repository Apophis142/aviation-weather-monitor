import pytest

from src.pirep_nlp import _load_terms, analyze_remarks, flight_phase


@pytest.mark.parametrize(
    "remarks, expected",
    [
        (None, "unknown"),
        ("  ", "unknown"),
        ("ZOB", "unknown"),
        ("DURC ZOB", "climb"),
        ("DURD. ZDVWC", "descent"),
        ("during descent", "descent"),
        ("LIGHT RAIN ON  FINAL", "approach"),
        ("DURC CLIMBOUT", "climb"),
        ("DURC/DURD", "unknown"),
        ("DURCANCEL", "unknown"),
        ("ON FINALIZED ROUTE", "unknown"),
    ],
)
def test_flight_phase(remarks, expected):
    assert flight_phase(remarks) == expected


@pytest.mark.parametrize(
    "text, hazards, severity",
    [
        (None, [], "unknown"),
        ("LGT CHOP DURD RWY 17L", ["turbulence"], "light"),
        ("MOD CHOP", ["turbulence"], "moderate"),
        ("APCH LGT IN SIGHT", [], "unknown"),
        ("APCH LGT TURB", ["turbulence"], "unknown"),
        ("LLWS +/-15 KT SFC-008 DURC RY22 JFK", ["wind_shear"], "unknown"),
        ("MOD MTW", ["other"], "moderate"),
        ("NEG LLWS. DURD", [], "unknown"),
        ("LLWS NEG", [], "unknown"),
        ("LLWS ADVISORIES IN EFFECT. NO WIND SHEAR REPORTED", [], "unknown"),
        ("NIL ICE/TURB", [], "unknown"),
        ("NEG ICE LGT CHOP", ["turbulence"], "light"),
        ("LGT TURB NEG ICING", ["turbulence"], "light"),
        ("POSSIBLE ICING", [], "unknown"),
        ("OCNL CHOP DURC SMOOTH DURD", ["turbulence"], "unknown"),
        ("LIGHT RAIN AND LIGHT CHOP", ["precipitation", "turbulence"], "light"),
        ("LGT-MOD TURB", ["turbulence"], "unknown"),
        ("LIGHT TO MODERATE TURBULENCE", ["turbulence"], "unknown"),
        ("MOD TURB SEV ICING", ["turbulence", "icing"], "unknown"),
        ("TURB TURBULENCE", ["turbulence"], "unknown"),
    ],
)
def test_mentions(text, hazards, severity):
    result = analyze_remarks(text)
    assert result["hazards"] == hazards
    assert result["severity"] == severity


def test_phase_survives_negation():
    assert analyze_remarks("SMOOTH ON FINAL NEG TURB RWY 16") == {
        "flight_phase": "approach",
        "hazards": [],
        "severity": "unknown",
    }


def test_reject_conflicting_dictionary(tmp_path):
    path = tmp_path / "conflict.csv"
    path.write_text("code,category,value\nABC,phase,climb\nabc,phase,descent\n")
    with pytest.raises(ValueError, match="duplicate"):
        _load_terms(path)
