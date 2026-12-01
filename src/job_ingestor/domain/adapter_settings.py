from collections.abc import Mapping
from dataclasses import dataclass
from string import Formatter

from job_ingestor.domain.errors import InvalidAdapterSetting
from job_ingestor.domain.result import Err, Ok, Result

type SettingValue = str | int
type SettingValues = Mapping[str, SettingValue]


@dataclass(frozen=True, slots=True)
class TemplateSetting:
    name: str
    placeholders: frozenset[str]


@dataclass(frozen=True, slots=True)
class CountSetting:
    name: str


type SettingSpec = TemplateSetting | CountSetting


def validate_settings(
    kind: str, specs: tuple[SettingSpec, ...], values: Mapping[str, object]
) -> Result[dict[str, SettingValue], InvalidAdapterSetting]:
    missing = [spec.name for spec in specs if spec.name not in values]
    if missing:
        return Err(InvalidAdapterSetting(kind, missing[0], "missing"))
    return validate_values(kind, specs, values)


def validate_values(
    kind: str, specs: tuple[SettingSpec, ...], values: Mapping[str, object]
) -> Result[dict[str, SettingValue], InvalidAdapterSetting]:
    by_name = {spec.name: spec for spec in specs}
    valid: dict[str, SettingValue] = {}
    for name, value in values.items():
        spec = by_name.get(name)
        if spec is None:
            return Err(InvalidAdapterSetting(kind, name, "unknown setting"))
        checked = _validate(kind, spec, value)
        if not checked:
            return checked
        valid[name] = checked.value
    return Ok(valid)


def _validate(
    kind: str, spec: SettingSpec, value: object
) -> Result[SettingValue, InvalidAdapterSetting]:
    match spec:
        case CountSetting(name):
            return _positive_int(kind, name, value)
        case TemplateSetting(name, allowed):
            return _template(kind, name, allowed, value)


def _positive_int(kind: str, name: str, value: object) -> Result[int, InvalidAdapterSetting]:
    if isinstance(value, bool) or not isinstance(value, int):
        return Err(InvalidAdapterSetting(kind, name, "must be an integer"))
    if value < 1:
        return Err(InvalidAdapterSetting(kind, name, "must be at least 1"))
    return Ok(value)


def _template(
    kind: str, name: str, allowed: frozenset[str], value: object
) -> Result[str, InvalidAdapterSetting]:
    if not isinstance(value, str) or not value.strip():
        return Err(InvalidAdapterSetting(kind, name, "must be a non-empty string"))
    used = placeholders(value)
    if used is None:
        return Err(InvalidAdapterSetting(kind, name, "malformed placeholder braces"))
    extra = sorted(used - allowed)
    if extra:
        allowed_text = ", ".join(f"{{{p}}}" for p in sorted(allowed)) or "none"
        reason = f"unsupported placeholder {{{extra[0]}}}, allowed: {allowed_text}"
        return Err(InvalidAdapterSetting(kind, name, reason))
    if _converts_a_value(value):
        # `{slug:>100000000}` would build a string of 100 MB on every crawl
        reason = "a placeholder takes no format spec or conversion, write {name} alone"
        return Err(InvalidAdapterSetting(kind, name, reason))
    return Ok(value)


def placeholders(template: str) -> frozenset[str] | None:
    try:
        return frozenset(name for _, name, _, _ in Formatter().parse(template) if name is not None)
    except ValueError:
        return None


def _converts_a_value(template: str) -> bool:
    """Whether a placeholder of a well-formed template has a `:spec` or a `!conversion`."""
    return any(spec or conversion for _, _, spec, conversion in Formatter().parse(template))
