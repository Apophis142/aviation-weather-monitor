"""Partial parser for PIREP remarks. Grammar and limitations: docs/pirep-remarks.md."""

import re
from fractions import Fraction
from pathlib import Path

from lark import Lark, Token, Transformer

from .pirep_nlp import _HAZARDS, _LEVELS, _PHASES

_PRECIP = {"RA", "SN", "SHRA", "SHSN", "DZ", "FZDZ", "FZRA", "RASN", "GR", "GS"}
_LEVEL = {
    **_LEVELS,
    "TRACE": "trace",
    "TRC": "trace",
    "HEAVY": "heavy",
    "HVY": "heavy",
    "LT": "light",
    "LGHT": "light",
    "LTE": "light",
    "MDT": "moderate",
    "SVR": "severe",
}
_FREQ = {
    "OCNL": "occasional",
    "CONS": "continuous",
    "CONT": "continuous",
    "INTMT": "intermittent",
    "FRQ": "frequent",
}
_STATUS = dict.fromkeys(("NO", "NEG", "NEGATIVE", "NIL", "WITHOUT", "NOT"), "negated")
_STATUS.update(POSS="possible", POSSIBLE="possible")
_STATUS.update(
    dict.fromkeys(
        (
            "ZERO",
            "NO SIGNS OF",
            "NOT ASSOCIATED WITH",
            "NOT REALLY",
            "NOT SO MUCH",
            "CLR OF CLOUDS AND",
        ),
        "negated",
    )
)
_STATUS.update({"UNKN": "possible", "CLOSE TO": "possible"})
_WEATHER = {
    **_HAZARDS,
    **dict.fromkeys(("VIRGA", "SHOWERS", "SHOWER", "VCSH", "ICE PELLETS", "PL"), "precipitation"),
    **dict.fromkeys(("HAZY", "FOGGED IN", "NO VISIBILITY", "ZERO VISIBILITY"), "low_visibility"),
    **{
        f"{modifier} {term}": "low_visibility"
        for modifier in ("LOW", "POOR", "REDUCED", "LOWER", "LWR", "DETERIORATING", "LIMITED")
        for term in ("VIS", "VSBY", "VISIBILITY")
    },
    **{
        f"{term} {modifier}": "low_visibility"
        for term in ("VIS", "VSBY", "VISIBILITY")
        for modifier in ("DECREASING", "DECLINING", "POOR", "REDUCED")
    },
    **dict.fromkeys(("TURBULENT", "TURBULANCE", "BUMPIES"), "turbulence"),
    **dict.fromkeys(
        ("MIXED ICE", "MIX ICE", "MIXED ICING", "MIX ICING", "CLR ICE", "ICG"), "icing"
    ),
    "WIND SHEER": "wind_shear",
    **dict.fromkeys(
        (
            "MNT WAVE",
            "WAVE ACTION",
            "WAVE ACTIVITY",
            "UPDRAFTS",
            "DOWNDRAFTS",
            "UP DRAFT",
            "DOWN DRAFT",
            "UDDF",
            "UDDFS",
            "DNDFT",
            "DDFS",
            "THUNDERSTORM",
            "THUNDERSTORMS",
            "TSTMS",
            "STORM",
            "STORMS",
            "LTNG",
            "CB",
            "MICROBURST",
            "TORNADO",
            "FUNNEL CLOUD",
            "WATERSPOUT",
        ),
        "other",
    ),
    **dict.fromkeys(
        _PRECIP | {"PRECIP", "PCPN", "PRECIPITATION", "HAIL", "DRIZZLE"}, "precipitation"
    ),
    **dict.fromkeys(("FOG", "FG", "HZ", "HAZE", "BR", "MIST"), "low_visibility"),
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
    **dict.fromkeys(("CLIMB", "CLB", "CLIMBED", "DUR C", "DURGC", "AFTER DEPARTURE"), "climb"),
    **dict.fromkeys(
        ("DESCENT", "DSCNT", "DSND", "DESCENDED", "DUR D", "DURGD", "DSCNDING"), "descent"
    ),
    **dict.fromkeys(("TKOF", "TAKEOFF", "TAKE OFF", "TAKING OFF"), "takeoff"),
    **dict.fromkeys(("LDG", "LNDG", "LANDED", "LANDING", "TOUCHDOWN", "ROLLOUT"), "landing"),
    **dict.fromkeys(("FAP", "BASE LEG", "AT FAF", "VISUAL APPROACH"), "approach"),
    "CLIMB OUT": "climb",
    "CLIMBING": "climb",
    "IN CLIMB": "climb",
    "IN DESCENT": "descent",
    "DESCENDING": "descent",
    "CRUISING": "cruise",
    "SHORT FINAL": "approach",
    "FINAL": "approach",
    "FNL": "approach",
    "RCA": "cruise",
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
    variable = re.fullmatch(r"(?:VIS|FV) *(\d+)V(\d+)(?:SM)?", token)
    if variable:
        return min(map(int, variable.groups())) < 5
    parts = re.findall(r"\d+(?:[./]\d+)?", token)
    try:
        distance = sum(Fraction(value) for value in parts)
    except (ValueError, ZeroDivisionError):
        return False
    if "KM" in token:
        distance /= 1.609344
    elif "NM" in token:
        distance *= 1.15078
    strict_bound = re.search(r"<|LESS THAN|BELOW|BLW", token)
    return distance <= 5 if strict_bound else distance < 5


class _Facts(Transformer):
    def intensity(self, children):
        if children[0].type == "BORDERLINE":
            return ["unknown"]
        return [_LEVEL[t] for t in children if t.type == "LEVEL"]

    def event(self, children):
        thunderstorm = False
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
            elif part.type == "ICING":
                hazard = "icing"
            elif part.type in ("CAT", "TURB"):
                hazard = "turbulence"
            elif part.type == "LIGHTNING":
                hazard = "other"
            elif part.type == "WIND_SHEAR":
                hazard = "wind_shear"
            elif part.type in ("STORM_RAIN", "SIGNED_PRECIP"):
                thunderstorm = part.type == "STORM_RAIN"
                hazard = "precipitation"
                if part.startswith(("-", "+")):
                    levels = ["light" if part.startswith("-") else "heavy"]
            elif part.type == "VISIBILITY" and _low_visibility(part):
                hazard = "low_visibility"
            elif part.type == "SUFFIX":
                status = "advisory" if part.startswith(("A", "WARN", "DEPICTED")) else "negated"
            elif part.type == "POST_LEVEL":
                freq, level = part.split()
                frequency = _FREQ[freq]
                levels = [_LEVEL[level]]
        if hazard:
            event = dict(hazard=hazard, status=status, levels=levels, frequency=frequency)
            if thunderstorm:
                return [event, dict(event, hazard="other", levels=[])]
            return [event]
        return None

    def start(self, children):
        phases, runways, events = [], [], []
        inherited = "observed"
        for idx, item in enumerate(children):
            if isinstance(item, list):
                for event in item:
                    if not event["status"]:
                        event["status"] = (
                            "observed" if event["levels"] or event["frequency"] else inherited
                        )
                    events.append(event)
                    inherited = event["status"]
                continue
            if isinstance(item, Token):
                if item.type == "JOIN":
                    continue
                if item.type == "PHASE":
                    phases.append(_PHASE[item])
                elif item.type == "APPROACH":
                    phases.append("approach")
                elif item.type == "DEPARTURE":
                    phases.append("takeoff")
                elif item.type == "RUNWAY":
                    number = re.sub(r"^(?:RWY|RY|RUNWAY)", "", item.replace(" ", ""))
                    runways.append(number.zfill(3 if number[-1].isalpha() else 2))
                    if idx + 1 < len(children):
                        following = children[idx + 1]
                        if isinstance(following, Token) and following in ("DEP", "DEPARTURE"):
                            phases.append("takeoff")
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
    # A specific segment takes precedence over the surrounding manoeuvre.
    if "approach" in phases and phases <= {"descent", "approach", "landing"}:
        phases = {"approach"}
    elif phases == {"descent", "landing"}:
        phases = {"landing"}
    elif phases == {"climb", "takeoff"}:
        phases = {"climb"}
    levels = {level for event in events for level in event["levels"]}
    severity = next(iter(levels)) if len(levels) == 1 else "unknown"
    return dict(
        hazards=list(dict.fromkeys(e["hazard"] for e in events)),
        severity=severity if severity in _LEVELS.values() else "unknown",
        flight_phase=next(iter(phases)) if len(phases) == 1 else "unknown",
    )
