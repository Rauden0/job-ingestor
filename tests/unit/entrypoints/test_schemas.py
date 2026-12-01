from dataclasses import fields

from job_ingestor.domain.source import SourceSettings
from job_ingestor.entrypoints.schemas import SettingsBody


def test_settings_body_has_exactly_the_domain_fields() -> None:
    assert set(SettingsBody.model_fields) == {f.name for f in fields(SourceSettings)}


def test_settings_body_round_trips_every_field() -> None:
    settings = SourceSettings(
        location_filter="brno",
        source_key="key",
        host="acme.wd3.myworkdayjobs.com",
        site="careers",
        search_text="python",
        locality="praha",
        category="it",
        max_pages=3,
        feed_url="https://a.cz/feed",
        page_urls=("https://a.cz/1", "https://a.cz/2"),
        sitemap_url="https://a.cz/sitemap.xml",
        url_pattern="/job/",
    )
    assert SettingsBody.from_domain(settings).to_domain() == settings
