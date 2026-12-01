import random
from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.domain.posting import (
    MAX_EXTERNAL_ID_BYTES,
    Posting,
    PostingRef,
    fingerprint,
    storable_id,
)
from job_ingestor.domain.source import SourceDraft, SourceKind, SourceSettings
from job_ingestor.infrastructure.db.fingerprint_store import FingerprintStore
from job_ingestor.infrastructure.db.source_repository import SourceRepository

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)


def posting(external_id: str, title: str = "Developer") -> Posting:
    return Posting(external_id, f"https://acme.com/{external_id}", title, "acme", "Brno", "<p/>")


async def source_id(
    engine: AsyncEngine,
    slug: str = "acme",
    kind: SourceKind = SourceKind.LEVER,
    source_key: str | None = None,
) -> int:
    draft = SourceDraft(kind, slug, SourceSettings(source_key=source_key))
    added = await SourceRepository(engine).add(draft, NOW)
    return added.unwrap().id


async def test_nothing_is_known_for_a_new_source(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    assert (await store.known(await source_id(engine))).unwrap() == {}


async def test_remembered_postings_are_known_by_fingerprint(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    sid = await source_id(engine)
    postings = (posting("1"), posting("2"))

    assert await store.remember(sid, postings)

    assert (await store.known(sid)).unwrap() == {p.external_id: fingerprint(p) for p in postings}


async def test_changed_posting_replaces_its_fingerprint(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    sid = await source_id(engine)
    await store.remember(sid, (posting("1"),))

    changed = posting("1", title="Senior Developer")
    await store.remember(sid, (changed,))

    assert (await store.known(sid)).unwrap() == {"1": fingerprint(changed)}


async def test_fingerprints_are_kept_per_source(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    first, second = await source_id(engine, "a"), await source_id(engine, "b")
    await store.remember(first, (posting("1"),))

    assert (await store.known(second)).unwrap() == {}


async def test_remembering_nothing_touches_nothing(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    assert await store.remember(await source_id(engine), ())


async def test_fingerprints_go_with_their_source(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    sid = await source_id(engine)
    await store.remember(sid, (posting("1"),))

    async with engine.begin() as connection:
        await connection.execute(text("DELETE FROM source WHERE id = :id"), {"id": sid})

    assert (await store.known(sid)).unwrap() == {}


async def test_more_postings_than_one_statement_can_bind(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    sid = await source_id(engine)
    many = tuple(posting(str(n)) for n in range(12_000))

    assert await store.remember(sid, many)

    assert len((await store.known(sid)).unwrap()) == 12_000


async def test_forget_missing_drops_postings_a_complete_listing_no_longer_has(
    engine: AsyncEngine,
) -> None:
    store = FingerprintStore(engine)
    sid, other = await source_id(engine), await source_id(engine, "beta")
    assert await store.remember(sid, (posting("1"), posting("2"), posting("3")))
    assert await store.remember(other, (posting("1"),))

    assert await store.forget_missing(sid, ("2", "9"))

    assert set((await store.known(sid)).unwrap()) == {"2"}
    assert set((await store.known(other)).unwrap()) == {"1"}


async def test_forget_missing_with_an_empty_listing_forgets_the_source(
    engine: AsyncEngine,
) -> None:
    store = FingerprintStore(engine)
    sid = await source_id(engine)
    assert await store.remember(sid, tuple(posting(str(i)) for i in range(40_000)))

    assert await store.forget_missing(sid, tuple(str(i) for i in range(1, 40_000)))
    assert set((await store.known(sid)).unwrap()) == {str(i) for i in range(1, 40_000)}
    assert await store.forget_missing(sid, ())
    assert (await store.known(sid)).unwrap() == {}


async def test_forget_drops_only_the_given_postings_of_the_source(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    sid, other = await source_id(engine), await source_id(engine, "beta")
    assert await store.remember(sid, (posting("1"), posting("2"), posting("3")))
    assert await store.remember(other, (posting("1"),))

    assert await store.forget(sid, ("1", "3", "9"))
    assert await store.forget(sid, ())

    assert set((await store.known(sid)).unwrap()) == {"2"}
    assert set((await store.known(other)).unwrap()) == {"1"}


async def test_undelivered_posting_is_forgotten_by_every_source_publishing_under_its_key(
    engine: AsyncEngine,
) -> None:
    """The 16 jobs.cz searches publish under `jobs.cz`; a dead-lettered event names only that
    key, so every search that remembers the posting forgets it."""
    store = FingerprintStore(engine)
    lekar = await source_id(engine, "lekar-brno", SourceKind.JOBSCZ, "jobs.cz")
    praha = await source_id(engine, "all-praha", SourceKind.JOBSCZ, "jobs.cz")
    by_slug = await source_id(engine, "jobs.cz", SourceKind.JOBSCZ)
    empty_key = await source_id(engine, "jobs.cz-2", SourceKind.JOBSCZ, "")
    other_key = await source_id(engine, "seznam", SourceKind.JOBSCZ, "other.cz")
    other_kind = await source_id(engine, "jobs.cz", SourceKind.LEVER)
    every = (lekar, praha, by_slug, empty_key, other_key, other_kind)
    for sid in every:
        assert await store.remember(sid, (posting("7"), posting("8")))

    assert await store.forget_undelivered(PostingRef(SourceKind.JOBSCZ, "jobs.cz", "7"))

    known = {sid: set((await store.known(sid)).unwrap()) for sid in every}
    assert known == {
        lekar: {"8"},
        praha: {"8"},
        by_slug: {"8"},
        empty_key: {"7", "8"},
        other_key: {"7", "8"},
        other_kind: {"7", "8"},
    }


async def test_undelivered_posting_of_a_source_without_a_key_matches_its_slug(
    engine: AsyncEngine,
) -> None:
    store = FingerprintStore(engine)
    sid = await source_id(engine, "acme")
    assert await store.remember(sid, (posting("7"),))

    assert await store.forget_undelivered(PostingRef(SourceKind.LEVER, "acme", "7"))

    assert (await store.known(sid)).unwrap() == {}


async def test_forgetting_an_unknown_posting_changes_nothing(engine: AsyncEngine) -> None:
    store = FingerprintStore(engine)
    sid = await source_id(engine, "acme")
    assert await store.remember(sid, (posting("7"),))

    assert await store.forget_undelivered(PostingRef(SourceKind.LEVER, "nobody", "7"))

    assert set((await store.known(sid)).unwrap()) == {"7"}


async def test_longest_storable_external_id_fits_the_index(engine: AsyncEngine) -> None:
    """Random multi-byte text does not compress, so this is the worst case for the btree."""
    store = FingerprintStore(engine)
    sid = await source_id(engine)
    alphabet = "ěščřžýáíéůúťďňó" + "".join(chr(c) for c in range(0x4E00, 0x4E00 + 200))
    picked = random.Random(7).choices(alphabet, k=MAX_EXTERNAL_ID_BYTES)
    longest = "".join(picked).encode()[:MAX_EXTERNAL_ID_BYTES].decode(errors="ignore")
    assert storable_id(posting(longest))

    assert await store.remember(sid, (posting(longest),))

    assert longest in (await store.known(sid)).unwrap()
