"""Small, offline rule set for PIREP /RM remarks."""

import csv
import re
from pathlib import Path


def _load_terms(path):
    terms = {}
    with path.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            code = row["code"].strip().upper()
            if not code or code in terms:
                raise ValueError(f"Invalid or duplicate PIREP code: {code}")
            terms[code] = (row["category"], row["value"])
    return terms


_TERMS = _load_terms(Path(__file__).resolve().parents[1] / "docs" / "pirep-remarks.csv")
_PHASES = {
    "CLIMBOUT": "climb",
    "DURING CLIMB": "climb",
    "DURING DESCENT": "descent",
    "ON FINAL": "approach",
    "ON APPROACH": "approach",
    "ON APCH": _TERMS["APCH"][1],
    **{k: v for k, (category, v) in _TERMS.items() if category == "phase"},
}
_HAZARDS = {
    "CHOP": "turbulence",
    "TB": "turbulence",
    "TURBULENCE": "turbulence",
    "ICE": "icing",
    "ICING": "icing",
    "RIME": "icing",
    "WIND SHEAR": "wind_shear",
    "WINDSHEAR": "wind_shear",
    "RAIN": "precipitation",
    "SNOW": "precipitation",
    "LOW VISIBILITY": "low_visibility",
    **{k: v for k, (category, v) in _TERMS.items() if category == "phenomenon"},
}
_LEVELS = {
    "LGT": "light",
    "LIGHT": "light",
    "MOD": "moderate",
    "MODERATE": "moderate",
    "SEV": "severe",
    "SEVERE": "severe",
    "EXTRM": "extreme",
    "EXTREME": "extreme",
}


def _alternatives(mapping):
    return "|".join(re.escape(key) for key in mapping)


_PHASE = re.compile(rf"\b({_alternatives(_PHASES)})\b")
_LEVEL_WORD = rf"(?:{_alternatives(_LEVELS)})"
_LEVEL = re.compile(rf"\b{_LEVEL_WORD}\b")
_NEGATED_AFTER = re.compile(r" +(?:NEG|NEGATIVE|NIL|NOT REPORTED)(?=[.,;]|$)")
_ADVISORY = re.compile(r" +(?:ADVISORY|ADVISORIES|ALERT|ALERTS)\b")
_MENTION = re.compile(
    r"\b(?:(?P<exclude>NEG|NEGATIVE|NIL|NO|POSSIBLE|POSS|WITHOUT) +)?"
    r"(?:ANY |OTHER |SIGNIFICANT |REPORTED |SIG |OCNL )*"
    rf"(?P<levels>{_LEVEL_WORD}(?:(?: *[-/] *| TO ){_LEVEL_WORD})? )?"
    rf"(?P<term>{_alternatives(_HAZARDS)})\b"
)


def _normalize(remarks):
    return " ".join((remarks or "").upper().split())


def flight_phase(remarks: str | None) -> str:
    """Keep the phase unknown if a single remark describes multiple phases."""
    phases = {_PHASES[key] for key in _PHASE.findall(_normalize(remarks))}
    return next(iter(phases)) if len(phases) == 1 else "unknown"


def analyze_remarks(remarks: str | None) -> dict:
    """Summarize explicit mentions, keeping severity unknown for mixed levels."""
    text = _normalize(remarks)
    hazards = []
    levels = set()
    excluded = False
    end = 0
    for match in _MENTION.finditer(text):
        gap = text[end : match.start()].strip()
        end = match.end()
        # Carry negation through lists (NIL ICE/TURB), not a new qualified event.
        excluded = bool(match["exclude"]) or (
            excluded and gap in {"/", "OR", "AND"} and not match["levels"]
        )
        if excluded or _NEGATED_AFTER.match(text, end) or _ADVISORY.match(text, end):
            continue
        hazard = _HAZARDS[match["term"]]
        if hazard == "mountain_wave":
            hazard = "other"
        if hazard not in hazards:
            hazards.append(hazard)
        # APCH LGT denotes approach lighting, not a severity modifier.
        if not (gap.endswith("APCH") and match["levels"] == "LGT "):
            levels.update(_LEVELS[key] for key in _LEVEL.findall(match["levels"] or ""))
    return {
        "flight_phase": flight_phase(text),
        "hazards": hazards,
        "severity": next(iter(levels)) if len(levels) == 1 else "unknown",
    }
