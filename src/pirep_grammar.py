"""Partial parser for PIREP remarks. Grammar and limitations: docs/pirep-remarks.md."""

import re
from fractions import Fraction
from pathlib import Path

from lark import Lark, Token, Transformer

from .pirep_nlp import _HAZARDS, _LEVELS, _PHASES

_PRECIP = {"RA", "SN", "SHRA", "SHSN", "DZ", "FZDZ", "FZRA", "RASN", "GR", "GS"}
_LEVEL = {**_LEVELS, "TRACE": "trace", "TRC": "trace", "HEAVY": "heavy", "LT": "light"}
_FREQ = {"OCNL": "occasional", "CONS": "continuous", "CONT": "continuous", "INTMT": "intermittent"}
_STATUS = dict.fromkeys(("NO", "NEG", "NEGATIVE", "NIL", "WITHOUT", "NOT"), "negated")
_STATUS.update(POSS="possible", POSSIBLE="possible")
_WEATHER = {
    **_HAZARDS,
    **dict.fromkeys(
        _PRECIP | {"PRECIP", "PCPN", "PRECIPITATION", "HAIL", "DRIZZLE"}, "precipitation"
    ),
    **dict.fromkeys(
        ("FOG", "FG", "HZ", "HAZE", "BR", "MIST", "POOR VISIBILITY", "LOW VIS"), "low_visibility"
    ),
    **dict.fromkeys(
        (
            "MTN WAVE",
            "MTN WV",
            "MOUNTAIN WAVE",
            "TS",
            "TSTM",
            "VCTS",
            "LTG",
            "LIGHTNING",
            "UPDRAFT",
            "DOWNDRAFT",
        ),
        "other",
    ),
    "BUMPY": "turbulence",
    "BUMPS": "turbulence",
    "BUMP": "turbulence",
    "RIME ICE": "icing",
    "RIME ICING": "icing",
    "CLR ICING": "icing",
    "WS": "wind_shear",
    "LOW LEVEL WIND SHEAR": "wind_shear",
}
_WEATHER["MTW"] = "other"
_PHASE = {
    **_PHASES,
    "CLIMB OUT": "climb",
    "CLIMBING": "climb",
    "IN CLIMB": "climb",
    "IN DESCENT": "descent",
    "DESCENDING": "descent",
    "CRUISING": "cruise",
    "SHORT FINAL": "approach",
    "FINAL": "approach",
    "FNL": "approach",
    "ON TAKEOFF": "takeoff",
    "ON LANDING": "landing",
}


def _choices(mapping):
    return "|".join(re.escape(key) for key in sorted(mapping, key=len, reverse=True))


def _parser():
    grammar = Path(__file__).with_name("pirep.lark").read_text(encoding="utf-8")
    for name, mapping in (
        ("PHASE", _PHASE),
        ("WEATHER", _WEATHER),
        ("LEVEL", _LEVEL),
        ("FREQUENCY", _FREQ),
        ("STATUS", _STATUS),
    ):
        grammar += rf"{name}.3: /(?:{_choices(mapping)})\b/" + "\n"
    grammar += rf"""
RANGE.4: /(?:-|\/|TO )(?= *(?:{_choices(_LEVEL)})\b)/
POST_LEVEL.5: /(?:{_choices(_FREQ)}) (?:{_choices(_LEVEL)})(?= *[.,;]| *$)/
"""
    return Lark(grammar, parser="lalr", lexer="basic")


_PARSER = _parser()


def _low_visibility(token):
    parts = re.findall(r"\d+(?:[./]\d+)?", token)
    try:
        distance = sum(Fraction(value) for value in parts)
    except (ValueError, ZeroDivisionError):
        return False
    if token.endswith("KM"):
        return distance < 5 * 1.609344
    return distance * (1.15078 if token.endswith("NM") else 1) < 5


class _Facts(Transformer):
    def intensity(self, children):
        return [_LEVEL[t] for t in children if t.type == "LEVEL"]

    def event(self, children):
        status = frequency = hazard = None
        levels = []
        for part in children:
            if isinstance(part, list):
                levels = part
            elif part.type == "STATUS":
                status = _STATUS[part]
            elif part.type == "FREQUENCY":
                frequency = _FREQ[part]
            elif part.type == "WEATHER":
                hazard = _WEATHER[part]
            elif part.type == "SIGNED_PRECIP":
                hazard = "precipitation"
                levels = ["light" if part.startswith("-") else "heavy"]
            elif part.type == "VISIBILITY" and _low_visibility(part):
                hazard = "low_visibility"
            elif part.type == "SUFFIX":
                status = "advisory" if part.startswith("A") else "negated"
            elif part.type == "POST_LEVEL":
                freq, level = part.split()
                frequency = _FREQ[freq]
                levels = [_LEVEL[level]]
        if hazard:
            return dict(hazard=hazard, status=status, levels=levels, frequency=frequency)
        return None

    def start(self, children):
        phases, runways, events = [], [], []
        inherited = "observed"
        for item in children:
            if isinstance(item, dict):
                if not item["status"]:
                    item["status"] = (
                        "observed" if item["levels"] or item["frequency"] else inherited
                    )
                events.append(item)
                inherited = item["status"]
                continue
            if isinstance(item, Token):
                if item.type == "JOIN":
                    continue
                if item.type == "PHASE":
                    phases.append(_PHASE[item])
                elif item.type == "RUNWAY":
                    number = re.sub(r"^(?:RWY|RY|RUNWAY)", "", item.replace(" ", ""))
                    runways.append(number.zfill(3 if number[-1].isalpha() else 2))
            inherited = "observed"
        return dict(events=events, phases=phases, runways=runways)


def parse_remarks(remarks: str | None) -> dict:
    """Return individual mentions, including negations, and explicit phases and runways."""
    text = " ".join((remarks or "").upper().split())
    return _Facts().transform(_PARSER.parse(text))


def analyze_remarks(remarks: str | None) -> dict:
    """Project the parse onto the same three fields as the original classifier."""
    report = parse_remarks(remarks)
    events = [e for e in report["events"] if e["status"] == "observed"]
    phases = set(report["phases"])
    if phases == {"descent", "approach"}:
        phases = {"approach"}
    levels = {level for event in events for level in event["levels"]}
    severity = next(iter(levels)) if len(levels) == 1 else "unknown"
    return dict(
        hazards=list(dict.fromkeys(e["hazard"] for e in events)),
        severity=severity if severity in _LEVELS.values() else "unknown",
        flight_phase=next(iter(phases)) if len(phases) == 1 else "unknown",
    )
