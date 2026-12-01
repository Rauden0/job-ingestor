import pytest

from job_ingestor.domain.posting import (
    MAX_EXTERNAL_ID_BYTES,
    Posting,
    changed_postings,
    deduplicate,
    filter_by_location,
    fingerprint,
    has_web_url,
    sanitized,
    storable_id,
    without_lone_surrogates,
)


def posting(
    external_id: str = "1", location: str | None = "Brno", text: str = "<p>a</p>"
) -> Posting:
    return Posting(external_id, f"https://x/{external_id}", "Dev", "Acme", location, text)


def test_fingerprint_ignores_whitespace_changes() -> None:
    assert fingerprint(posting(text="<p>a  b</p>")) == fingerprint(posting(text="<p>a\nb</p>"))


def test_fingerprint_changes_with_content() -> None:
    assert fingerprint(posting(text="<p>a</p>")) != fingerprint(posting(text="<p>b</p>"))


def test_filter_by_location_is_case_insensitive_and_drops_unknown() -> None:
    items = (posting("1", "BRNO, CZ"), posting("2", "Prague"), posting("3", None))
    assert filter_by_location(items, "brno|remote") == (items[0],)


def test_filter_by_location_without_pattern_keeps_all() -> None:
    items = (posting("1", None),)
    assert filter_by_location(items, None) == items


def test_deduplicate_keeps_last_posting_per_id() -> None:
    first, second = posting("1", text="a"), posting("1", text="b")
    assert deduplicate((first, second, posting("2"))) == (second, posting("2"))


def test_changed_postings_returns_new_and_modified_only() -> None:
    same, modified, new = posting("1"), posting("2", text="new"), posting("3")
    known = {"1": fingerprint(same), "2": fingerprint(posting("2", text="old"))}
    assert changed_postings((same, modified, new), known) == (modified, new)


@pytest.mark.parametrize(
    ("url", "kept"),
    [
        ("https://acme.com/jobs/1", True),
        ("HTTP://acme.com", True),
        ("javascript:alert(1)", False),
        ("data:text/html,<script>", False),
        ("/jobs/1", False),
        ("https:///nohost", False),
        ("", False),
    ],
)
def test_has_web_url_accepts_only_http_links(url: str, kept: bool) -> None:
    assert has_web_url(Posting("1", url, "Dev", "Acme", None, "")) is kept


@pytest.mark.parametrize(
    ("text", "clean"),
    [
        ("plain Plzeň", "plain Plzeň"),
        ("lone \ud800 high", "lone \ufffd high"),
        ("lone \udc00 low", "lone \ufffd low"),
        ("split pair \ud83d\ude00", "split pair \U0001f600"),
        ("\ude00\ud83d reversed", "\ufffd\ufffd reversed"),
    ],
)
def test_without_lone_surrogates_keeps_pairs_and_replaces_the_rest(text: str, clean: str) -> None:
    assert without_lone_surrogates(text) == clean


def test_posting_with_lone_surrogates_can_be_fingerprinted_once_sanitized() -> None:
    broken = Posting("7\ud800", "https://x/7", "Dev \udfff", "Acme", "Brno\ud800", "<p>\ud800</p>")
    with pytest.raises(UnicodeEncodeError):
        fingerprint(broken)

    clean = sanitized(broken)

    assert fingerprint(clean)
    assert clean.external_id == "7\ufffd"
    assert (clean.title, clean.location) == ("Dev \ufffd", "Brno\ufffd")
    assert sanitized(posting()) == posting()


NUL = chr(0)


def test_sanitized_drops_nul_from_every_field_but_the_id() -> None:
    dirty = Posting(f"7{NUL}", "https://x/7", f"Dev{NUL}", "Acme", f"Br{NUL}no", f"<p>{NUL}</p>")
    clean = sanitized(dirty)
    assert (clean.title, clean.location, clean.description_html) == ("Dev", "Brno", "<p></p>")
    assert clean.external_id == f"7{NUL}"


@pytest.mark.parametrize(
    ("external_id", "storable"),
    [
        ("12345", True),
        ("x" * MAX_EXTERNAL_ID_BYTES, True),
        ("x" * (MAX_EXTERNAL_ID_BYTES + 1), False),
        ("ž" * (MAX_EXTERNAL_ID_BYTES // 2), True),
        ("ž" * (MAX_EXTERNAL_ID_BYTES // 2 + 1), False),
        (f"12{NUL}3", False),
    ],
)
def test_storable_id_fits_postgres_and_its_index(external_id: str, storable: bool) -> None:
    assert storable_id(posting(external_id)) is storable
