import httpx

from job_ingestor.application.forwarding import ForwardToMatcher
from job_ingestor.domain.adapter_settings import validate_settings
from job_ingestor.domain.source import SourceKind
from job_ingestor.infrastructure.adapters.registry import RegistryAdapterFactory, adapter_catalog
from job_ingestor.infrastructure.container import build_container
from job_ingestor.infrastructure.http import HostThrottle, HttpClient, UrlGuard, build_client
from job_ingestor.infrastructure.settings import Settings
from tests.unit.adapters.support import SEEDED_SETTINGS, make_source
from tests.unit.fakes import PublicResolver, mock_transport


async def test_container_graph_is_complete() -> None:
    container = build_container(Settings())
    await container.close()


def test_catalog_covers_every_source_kind() -> None:
    assert set(adapter_catalog().specs) == set(SourceKind)


def test_seeded_settings_make_every_adapter_usable() -> None:
    for kind, specs in adapter_catalog().specs.items():
        result = validate_settings(kind, specs, SEEDED_SETTINGS.get(kind.value, {}))
        assert result, result


async def test_factory_builds_every_kind_from_seeded_settings() -> None:
    client = build_client(1.0, 1)
    factory = RegistryAdapterFactory(
        HttpClient(client, HostThrottle(0.0), UrlGuard(PublicResolver()))
    )
    built = {kind: factory.build(kind, SEEDED_SETTINGS.get(kind.value, {})) for kind in SourceKind}
    assert all(adapter is not None for adapter in built.values())
    await client.aclose()


async def test_factory_uses_configured_url() -> None:
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        return httpx.Response(200, json=[])

    client = httpx.AsyncClient(transport=mock_transport(handler))
    factory = RegistryAdapterFactory(
        HttpClient(client, HostThrottle(0.0), UrlGuard(PublicResolver()))
    )
    breezy = factory.build(SourceKind.BREEZY, {"api_url": "https://{slug}.breezy.example/json"})
    assert breezy is not None

    await breezy.fetch(make_source(SourceKind.BREEZY))

    assert requested == ["https://acme.breezy.example/json"]
    await client.aclose()


async def test_container_provides_the_forwarding_pieces_without_a_broker() -> None:
    container = build_container(Settings(repeater_concurrency=2, repeater_rate_per_s=1))
    assert await container.get(ForwardToMatcher) is await container.get(ForwardToMatcher)
    await container.close()
