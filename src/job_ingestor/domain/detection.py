import re

from job_ingestor.domain.source import SourceDraft, SourceKind, SourceSettings

_SLUG = r"([A-Za-z0-9][A-Za-z0-9._-]*)"

# The slug follows a literal host, so every match attempt starts at that literal.
_SLUG_AFTER_HOST: tuple[tuple[SourceKind, re.Pattern[str]], ...] = (
    (
        SourceKind.GREENHOUSE,
        re.compile(rf"(?:job-)?boards\.greenhouse\.io/(?:embed/job_board\?for=)?{_SLUG}"),
    ),
    (SourceKind.GREENHOUSE, re.compile(rf"boards-api\.greenhouse\.io/v1/boards/{_SLUG}")),
    (SourceKind.LEVER, re.compile(rf"jobs\.(?:eu\.)?lever\.co/{_SLUG}")),
    (SourceKind.ASHBY, re.compile(rf"jobs\.ashbyhq\.com/{_SLUG}")),
    (SourceKind.SMARTRECRUITERS, re.compile(rf"(?:jobs|careers)\.smartrecruiters\.com/{_SLUG}")),
    (SourceKind.WORKABLE, re.compile(rf"apply\.workable\.com/{_SLUG}")),
)

# The slug is the subdomain in front of these hosts. Matching `slug\.host` forwards would retry
# every start inside a long run of slug characters (quadratic on a hostile page), so the host is
# found first and the slug read backwards from it, at most a DNS name's length.
_SLUG_BEFORE_HOST: tuple[tuple[SourceKind, re.Pattern[str]], ...] = (
    (SourceKind.RECRUITEE, re.compile(r"\.recruitee\.com")),
    (SourceKind.PERSONIO, re.compile(r"\.jobs\.personio\.(?:de|com)")),
    (SourceKind.BAMBOOHR, re.compile(r"\.bamboohr\.com")),
    (SourceKind.TEAMTAILOR, re.compile(r"\.teamtailor\.com")),
    (SourceKind.BREEZY, re.compile(r"\.breezy\.hr")),
    (SourceKind.PINPOINT, re.compile(r"\.pinpointhq\.com")),
)
_SUBDOMAIN_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-")
_MAX_SUBDOMAIN = 253

_WORKDAY = re.compile(r"\.(wd\d+)\.myworkdayjobs\.com/(?:[a-z]{2}-[A-Z]{2}/)?([A-Za-z0-9_-]+)")
_TENANT_CHARS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789-")

_IGNORED_SLUGS = frozenset({"api", "embed", "v1", "jobs", "www", "careers", "en-US"})


def detect_sources(text: str) -> tuple[SourceDraft, ...]:
    drafts = [*_drafts_after_host(text), *_drafts_before_host(text), *_workday_drafts(text)]
    unique = {(d.kind, d.slug): d for d in drafts if d.slug and d.slug not in _IGNORED_SLUGS}
    return tuple(unique.values())


def _drafts_after_host(text: str) -> list[SourceDraft]:
    return [
        SourceDraft(kind, match.group(1).rstrip("."))
        for kind, pattern in _SLUG_AFTER_HOST
        for match in pattern.finditer(text)
    ]


def _drafts_before_host(text: str) -> list[SourceDraft]:
    return [
        SourceDraft(kind, _subdomain_before(text, match.start()))
        for kind, pattern in _SLUG_BEFORE_HOST
        for match in pattern.finditer(text)
    ]


def _subdomain_before(text: str, end: int) -> str:
    start = _run_start(text, end, _SUBDOMAIN_CHARS, _MAX_SUBDOMAIN)
    return text[start:end].lstrip("._-").rstrip(".")


def _run_start(text: str, end: int, chars: frozenset[str], limit: int) -> int:
    start = end
    while start > max(0, end - limit) and text[start - 1] in chars:
        start -= 1
    return start


def _workday_drafts(text: str) -> list[SourceDraft]:
    drafts = []
    for match in _WORKDAY.finditer(text):
        tenant = text[_run_start(text, match.start(), _TENANT_CHARS, 63) : match.start()]
        if tenant:
            drafts.append(_workday_draft(tenant, *match.groups()))
    return drafts


def _workday_draft(tenant: str, instance: str, site: str) -> SourceDraft:
    host = f"{tenant}.{instance}.myworkdayjobs.com"
    return SourceDraft(SourceKind.WORKDAY, tenant, SourceSettings(host=host, site=site))
