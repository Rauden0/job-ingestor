from alembic import op
from sqlalchemy import Text, column, delete, table, tuple_
from sqlalchemy.dialects.postgresql import JSONB, insert

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

adapter_setting = table(
    "adapter_setting", column("kind", Text), column("name", Text), column("value", JSONB)
)

DEFAULTS: dict[str, dict[str, str | int]] = {
    "arbeitnow": {
        "api_url": "https://www.arbeitnow.com/api/job-board-api",
        "default_max_pages": 5,
    },
    "ashby": {
        "api_url": "https://api.ashbyhq.com/posting-api/job-board/{slug}",
    },
    "bamboohr": {
        "careers_url": "https://{slug}.bamboohr.com/careers",
    },
    "breezy": {
        "api_url": "https://{slug}.breezy.hr/json",
    },
    "greenhouse": {
        "api_url": "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs",
    },
    "jobscz": {
        "base_url": "https://www.jobs.cz",
        "default_max_pages": 5,
    },
    "lever": {
        "api_url": "https://api.lever.co/v0/postings/{slug}",
    },
    "personio": {
        "feed_url": "https://{slug}.jobs.personio.de/xml",
        "job_url": "https://{slug}.jobs.personio.de/job/{id}",
    },
    "pinpoint": {
        "api_url": "https://{slug}.pinpointhq.com/postings.json",
    },
    "recruitee": {
        "api_url": "https://{slug}.recruitee.com/api/offers/",
    },
    "remoteok": {
        "api_url": "https://remoteok.com/api",
    },
    "remotive": {
        "api_url": "https://remotive.com/api/remote-jobs",
    },
    "sitemap": {
        "default_max_pages": 200,
        "max_child_sitemaps": 20,
    },
    "smartrecruiters": {
        "api_url": "https://api.smartrecruiters.com/v1/companies/{slug}/postings",
        "job_url": "https://jobs.smartrecruiters.com/{slug}/{id}",
        "page_size": 100,
        "default_max_pages": 10,
    },
    "teamtailor": {
        "default_host": "{slug}.teamtailor.com",
        "feed_url": "https://{host}/jobs.rss",
        "page_size": 100,
        "default_max_pages": 10,
    },
    "workable": {
        "api_url": "https://apply.workable.com/api/v1/widget/accounts/{slug}",
    },
    "workday": {
        "api_url": "https://{host}/wday/cxs/{slug}/{site}",
        "site_url": "https://{host}/{site}",
        "page_size": 20,
        "default_max_pages": 10,
    },
}


def upgrade() -> None:
    rows = [
        {"kind": kind, "name": name, "value": value}
        for kind, values in DEFAULTS.items()
        for name, value in values.items()
    ]
    op.execute(
        insert(adapter_setting).values(rows).on_conflict_do_nothing(index_elements=["kind", "name"])
    )


def downgrade() -> None:
    keys = [(kind, name) for kind, values in DEFAULTS.items() for name in values]
    op.execute(
        delete(adapter_setting).where(
            tuple_(adapter_setting.c.kind, adapter_setting.c.name).in_(keys)
        )
    )
