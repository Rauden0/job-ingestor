import time

import pytest

from job_ingestor.infrastructure.robots import parse_robots, product_token

AGENT = "job-ingestor/0.1 (job search aggregator)"


def allows(robots_txt: str, path: str, agent: str = AGENT) -> bool:
    return parse_robots(robots_txt, agent).allows(f"https://acme.com{path}")


@pytest.mark.parametrize(
    ("robots_txt", "path", "allowed"),
    [
        # longest match wins, whatever the order of the lines
        ("User-agent: *\nDisallow: /\nAllow: /jobs/\n", "/jobs/1", True),
        ("User-agent: *\nDisallow: /\nAllow: /jobs/\n", "/about", False),
        ("User-agent: *\nAllow: /jobs/\nDisallow: /jobs/internal/\n", "/jobs/internal/1", False),
        # an allow and a disallow of the same length: the allow wins
        ("User-agent: *\nDisallow: /jobs\nAllow: /jobs\n", "/jobs/1", True),
        # wildcards
        ("User-agent: *\nDisallow: /*/private/\n", "/team/private/1", False),
        ("User-agent: *\nDisallow: /*/private/\n", "/team/public/1", True),
        ("User-agent: *\nDisallow: /*.pdf$\n", "/files/offer.pdf", False),
        ("User-agent: *\nDisallow: /*.pdf$\n", "/files/offer.pdf?download=1", True),
        ("User-agent: *\nDisallow: /jobs$\n", "/jobs", False),
        ("User-agent: *\nDisallow: /jobs$\n", "/jobs/1", True),
        ("User-agent: *\nDisallow: /*?sort=\n", "/jobs?sort=asc", False),
        ("User-agent: *\nDisallow: /*?sort=\n", "/jobs", True),
        ("User-agent: *\nDisallow: /job*s\n", "/job-offers", False),
        # empty disallow, comments, other records, line endings
        ("User-agent: *\nDisallow:\n", "/anything", True),
        ("# all\r\nUser-agent: * # everyone\r\nDisallow: /x # not x\r\n", "/x/1", False),
        (
            "User-agent: *\nCrawl-delay: 5\nSitemap: https://acme.com/s.xml\nDisallow: /x",
            "/x",
            False,
        ),
        ("\ufeffUser-agent: *\nDisallow: /x\n", "/x", False),
        ("Disallow: /\nUser-agent: *\nAllow: /\n", "/x", True),
        # percent-encoding is compared in one form
        ("User-agent: *\nDisallow: /a%3cd.html\n", "/a%3Cd.html", False),
        ("User-agent: *\nDisallow: /%7Ejoe/\n", "/~joe/cv", False),
        ("User-agent: *\nDisallow: /~joe/\n", "/%7Ejoe/cv", False),
        ("User-agent: *\nDisallow: /pracovni-nabídky/\n", "/pracovni-nab%C3%ADdky/1", False),
        ("User-agent: *\nDisallow: /a%2Fb\n", "/a/b", True),
        # robots.txt itself is always allowed
        ("User-agent: *\nDisallow: /\n", "/robots.txt", True),
        ("", "/anything", True),
    ],
)
def test_rules_follow_rfc_9309(robots_txt: str, path: str, allowed: bool) -> None:
    assert allows(robots_txt, path) is allowed


def test_group_of_the_crawler_replaces_the_star_group() -> None:
    robots_txt = "User-agent: *\nDisallow: /\n\nUser-agent: Job-Ingestor\nDisallow: /private/\n"
    assert allows(robots_txt, "/jobs/1")
    assert not allows(robots_txt, "/private/1")
    assert not allows(robots_txt, "/jobs/1", agent="other-bot/1.0")


def test_groups_naming_the_crawler_are_merged() -> None:
    robots_txt = (
        "User-agent: job-ingestor\nDisallow: /a/\n\n"
        "User-agent: other\nDisallow: /\n\n"
        "User-agent: job-ingestor\nDisallow: /b/\n"
    )
    assert not allows(robots_txt, "/a/1")
    assert not allows(robots_txt, "/b/1")
    assert allows(robots_txt, "/c/1")


def test_user_agent_lines_in_a_row_share_one_group() -> None:
    robots_txt = "User-agent: other\nUser-agent: job-ingestor/2.0\nDisallow: /x/\n"
    assert not allows(robots_txt, "/x/1")
    assert allows(robots_txt, "/x/1", agent="third")


def test_crawler_without_a_group_is_allowed_everything() -> None:
    assert allows("User-agent: other\nDisallow: /\n", "/jobs/1")


def test_malformed_url_is_refused() -> None:
    assert not parse_robots("", AGENT).allows("http://[::1/jobs")


def test_product_token_is_the_name_before_the_version() -> None:
    assert product_token(AGENT) == "job-ingestor"
    assert product_token(" Googlebot ") == "googlebot"


def test_many_wildcards_against_a_long_path_stay_fast() -> None:
    robots_txt = "User-agent: *\nDisallow: /" + "*a" * 200 + "b\n"
    started = time.monotonic()
    assert allows(robots_txt, "/" + "a" * 3000)
    assert time.monotonic() - started < 2
