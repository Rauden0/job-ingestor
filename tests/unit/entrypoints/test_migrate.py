from alembic.script import ScriptDirectory

from job_ingestor.entrypoints.cli import build_parser
from job_ingestor.entrypoints.migrate import unknown_revisions
from tests.infrastructure import alembic_config


def scripts() -> ScriptDirectory:
    return ScriptDirectory.from_config(alembic_config("postgresql+asyncpg://unused/db"))


def test_revisions_of_this_image_are_known() -> None:
    assert unknown_revisions(scripts(), ("0001",)) == ()
    assert unknown_revisions(scripts(), tuple(scripts().get_heads())) == ()
    assert unknown_revisions(scripts(), ()) == ()


def test_revision_of_a_newer_release_is_unknown() -> None:
    assert unknown_revisions(scripts(), ("0099",)) == ("0099",)


def test_parser_offers_migrate() -> None:
    assert build_parser().parse_args(["migrate"]).command == "migrate"
