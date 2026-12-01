import time

import pytest

from job_ingestor.domain.patterns import MAX_PATTERN_CHARS, pattern_matches, pattern_problem
from job_ingestor.domain.posting import location_matches
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import SourceDraft, SourceKind, SourceSettings, validate_draft


def test_catastrophic_pattern_matches_in_linear_time() -> None:
    started = time.perf_counter()
    assert not location_matches("a" * 100_000 + "!", "(a+)+$")
    assert not pattern_matches("(x+x+)+y", "x" * 100_000)
    assert time.perf_counter() - started < 1.0


def test_location_match_ignores_case_and_url_match_does_not() -> None:
    assert location_matches("Praha 4, ČESKO", "česko|brno")
    assert pattern_matches("/job/(Prague|Brno)", "https://jobs.sap.com/job/Brno-1")
    assert not pattern_matches("/job/brno", "https://jobs.sap.com/job/Brno-1")
    assert pattern_matches("(?i)prague|praha", "PRAGUE")


@pytest.mark.parametrize("pattern", [r"(a)\1", "(?=a)b", "(?<!x)y", "a" * (MAX_PATTERN_CHARS + 1)])
def test_patterns_re2_cannot_run_in_linear_time_are_refused(pattern: str) -> None:
    assert pattern_problem(pattern) is not None
    draft = SourceDraft(SourceKind.GREENHOUSE, "acme", SourceSettings(location_filter=pattern))
    assert not validate_draft(draft)


def test_a_stored_pattern_re2_refuses_matches_nothing() -> None:
    assert not location_matches("Brno", "(?=B)Brno")


@pytest.mark.parametrize(
    "pattern", [r"\bplzeň\b", r"ústí\B", r"\w+ republika$", r"Praha\W5", r"\\\bbrno"]
)
def test_a_location_filter_with_an_ascii_only_escape_is_refused(pattern: str) -> None:
    draft = SourceDraft(SourceKind.GREENHOUSE, "acme", SourceSettings(location_filter=pattern))

    result = validate_draft(draft)

    assert isinstance(result, Err)
    assert "ASCII" in result.error.message


@pytest.mark.parametrize(
    ("pattern", "location"),
    [
        ("plzeň|ústí", "PLZEŇ"),
        (r"[\pL\pN_]+ republika$", "Česká republika"),
        (r"české\s+budějovice", "České Budějovice, Czechia"),
        (r"back\\brno", "back\\brno"),  # an escaped backslash before a plain b
    ],
)
def test_a_location_filter_with_czech_letters_is_accepted_and_matches(
    pattern: str, location: str
) -> None:
    draft = SourceDraft(SourceKind.GREENHOUSE, "acme", SourceSettings(location_filter=pattern))

    assert validate_draft(draft)
    assert location_matches(location, pattern)


def test_a_url_pattern_may_use_word_boundaries() -> None:
    settings = SourceSettings(sitemap_url="https://x.cz/s.xml", url_pattern=r"/job\b")

    assert validate_draft(SourceDraft(SourceKind.SITEMAP, "x", settings))
