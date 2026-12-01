import re
from functools import lru_cache
from typing import Any

import re2

MAX_PATTERN_CHARS = 300
# Matched as pairs, so the second backslash of `\\b` starts no escape of its own.
_ESCAPE_RE = re.compile(r"\\(.)", re.DOTALL)
# RE2 knows only ASCII letters here: `\bplzeň\b` would never match.
_ASCII_ONLY_ESCAPES = frozenset("bBwW")


def pattern_problem(pattern: str) -> str | None:
    """Why a source setting pattern (`location_filter`, `url_pattern`) is refused. RE2 matches
    crawled text in time linear in the text whatever the pattern, so `(a+)+$` cannot stall the
    event loop; it has no backreferences or lookarounds, and such a pattern is refused when the
    source is registered."""
    if len(pattern) > MAX_PATTERN_CHARS:
        return f"at most {MAX_PATTERN_CHARS} characters"
    try:
        re2.compile(pattern, _options(ignore_case=False))
    except re2.error as exc:
        return _reason(exc)
    return None


def location_filter_problem(pattern: str) -> str | None:
    """Places have letters outside ASCII, so a filter must not rely on what RE2 takes for a
    word."""
    problem = pattern_problem(pattern)
    if problem is not None:
        return problem
    blind = next((c for c in _ESCAPE_RE.findall(pattern) if c in _ASCII_ONLY_ESCAPES), None)
    if blind is None:
        return None
    return (
        f"\\{blind} knows only ASCII letters and misses names like Plzeň: leave out \\b "
        r"and \B, and write [\pL\pN_] for \w ([^\pL\pN_] for \W)"
    )


def pattern_matches(pattern: str, text: str, ignore_case: bool = False) -> bool:
    """False for a pattern RE2 refuses, so an old source with such a pattern lists nothing
    (health `empty`) instead of failing every crawl."""
    compiled = _compiled(pattern, ignore_case)
    return compiled is not None and compiled.search(text) is not None


@lru_cache(maxsize=1024)
def _compiled(pattern: str, ignore_case: bool) -> Any:
    try:
        return re2.compile(pattern, _options(ignore_case))
    except re2.error:
        return None


def _options(ignore_case: bool) -> Any:
    options = re2.Options()
    options.log_errors = False
    options.case_sensitive = not ignore_case
    return options


def _reason(exc: Exception) -> str:
    detail = exc.args[0] if exc.args else exc
    return detail.decode(errors="replace") if isinstance(detail, bytes) else str(detail)
