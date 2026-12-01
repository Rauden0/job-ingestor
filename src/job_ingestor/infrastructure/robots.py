import re
import string
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from urllib.parse import quote, urlsplit

# RFC 9309 2.5: crawlers must parse at least the first 500 KiB.
MAX_PARSED_CHARS = 500 * 1024
_UNRESERVED = frozenset(string.ascii_letters + string.digits + "-._~")
_PERCENT_RE = re.compile(r"%([0-9A-Fa-f]{2})")
# Everything printable in US-ASCII stays as it is; `quote` only escapes the rest.
_ASCII_SAFE = "".join(chr(c) for c in range(0x21, 0x7F))


@dataclass(frozen=True, slots=True)
class Rule:
    allow: bool
    path: str

    def matches(self, path: str) -> bool:
        if self.path.endswith("$"):
            return _wildcard_match(self.path[:-1], path)
        return _wildcard_match(f"{self.path}*", path)


@dataclass(frozen=True, slots=True)
class RobotsTxt:
    """The rules of one robots.txt that apply to one crawler (RFC 9309)."""

    rules: tuple[Rule, ...]

    def allows(self, url: str) -> bool:
        """The longest matching rule decides; between an allow and a disallow of the same
        length the allow wins. A URL no rule matches is allowed."""
        path = _url_path(url)
        if path is None:
            return False
        if path == "/robots.txt":
            return True
        matching = [rule for rule in self.rules if rule.matches(path)]
        if not matching:
            return True
        return max(matching, key=lambda rule: (len(rule.path), rule.allow)).allow


@dataclass(frozen=True, slots=True)
class _Group:
    agents: tuple[str, ...]
    rules: tuple[Rule, ...]


def parse_robots(text: str, user_agent: str) -> RobotsTxt:
    """Rules of every group naming the crawler's product token, or else of every `*` group.
    Groups naming the same agent are merged, as RFC 9309 2.2.1 requires."""
    token = product_token(user_agent)
    groups = tuple(_groups(_records(text[:MAX_PARSED_CHARS])))
    own = [group for group in groups if token in group.agents]
    chosen = own or [group for group in groups if "*" in group.agents]
    return RobotsTxt(tuple(rule for group in chosen for rule in group.rules))


def product_token(user_agent: str) -> str:
    return re.split(r"[/\s]", user_agent.strip(), maxsplit=1)[0].lower()


def _records(text: str) -> Iterator[tuple[str, str]]:
    for line in text.removeprefix("\ufeff").splitlines():
        key, separator, value = line.split("#", 1)[0].partition(":")
        if separator:
            yield key.strip().lower(), value.strip()


def _groups(records: Iterable[tuple[str, str]]) -> Iterator[_Group]:
    agents: list[str] = []
    rules: list[Rule] = []
    for key, value in records:
        if key == "user-agent" and rules:
            yield _Group(tuple(agents), tuple(rules))
            agents, rules = [], []
        if key == "user-agent":
            agents.append(product_token(value))
        elif key in ("allow", "disallow") and agents and value:
            rules.append(Rule(key == "allow", _normalize(value)))
    if agents:
        yield _Group(tuple(agents), tuple(rules))


def _url_path(url: str) -> str | None:
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    path = parts.path or "/"
    return _normalize(f"{path}?{parts.query}" if parts.query else path)


def _normalize(path: str) -> str:
    """RFC 9309 2.2.2: non-ASCII octets are compared percent-encoded, percent-encoded
    unreserved characters decoded, other escapes in one (upper) case."""
    encoded = quote(path, safe=_ASCII_SAFE)
    return _PERCENT_RE.sub(_unescape_unreserved, encoded)


def _unescape_unreserved(match: re.Match[str]) -> str:
    char = chr(int(match.group(1), 16))
    return char if char in _UNRESERVED else f"%{match.group(1).upper()}"


def _wildcard_match(pattern: str, text: str) -> bool:
    """Whether all of `text` matches `pattern`, where `*` stands for any run of characters.
    Backtracks only to the last `*`, so the cost is at most len(pattern) * len(text)."""
    p = t = 0
    star, resume = -1, 0
    while t < len(text):
        if p < len(pattern) and pattern[p] == "*":
            star, resume = p, t
            p += 1
        elif p < len(pattern) and pattern[p] == text[t]:
            p += 1
            t += 1
        elif star >= 0:
            p, resume = star + 1, resume + 1
            t = resume
        else:
            return False
    return all(char == "*" for char in pattern[p:])
