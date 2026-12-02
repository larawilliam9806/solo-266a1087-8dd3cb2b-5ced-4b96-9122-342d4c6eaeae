import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import create_app
from app.models import PodSpec
from app.store import QuotaExceededError, ReservationStore


@pytest.fixture
def client() -> AsyncClient:
    transport = ASGITransport(app=create_app())
    return AsyncClient(transport=transport, base_url="http://test")


@pytest.mark.asyncio
async def test_health_and_builtin_namespaces(client: AsyncClient):
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}

    resp = await client.get("/namespaces")
    assert resp.status_code == 200
    by_name = {item["namespace"]: item for item in resp.json()}
    assert set(by_name) == {"team-a", "team-b"}
    assert by_name["team-a"]["quota_mib"] == 1024
    assert by_name["team-a"]["default_memory_mib"] == 128
    assert by_name["team-a"]["default_version"] == 1
    assert by_name["team-b"]["quota_mib"] == 512
    assert by_name["team-b"]["default_memory_mib"] == 64
    assert all(item["used_mib"] == 0 for item in by_name.values())


@pytest.mark.asyncio
async def test_reservation_applies_default_and_max_rule(client: AsyncClient):
    # Pod 1: no requests at all -> two app containers at default 128 MiB = 256.
    # Pod 2: app sum 100+100=200, init max 300 -> usage 300.
    # Pod 3: app sum 200, init containers 50 and 150 -> usage 200.
    payload = {
        "namespace": "team-a",
        "pods": [
            {"containers": [{"name": "c1"}, {"name": "c2"}]},
            {
                "containers": [
                    {"name": "c1", "resources": {"requests": {"memory": 100}}},
                    {"name": "c2", "resources": {"requests": {"memory": "100Mi"}}},
                ],
                "initContainers": [
                    {"name": "i1", "resources": {"requests": {"memory": 300}}}
                ],
            },
            {
                "containers": [
                    {"name": "c1", "resources": {"requests": {"memory": 200}}}
                ],
                "initContainers": [
                    {"name": "i1", "resources": {"requests": {"memory": 50}}},
                    {"name": "i2", "resources": {"requests": {"memory": 150}}},
                ],
            },
        ],
    }
    resp = await client.post("/reservations", json=payload)
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["reserved_mib"] == 256 + 300 + 200
    assert body["pod_count"] == 3
    assert body["remaining_mib"] == 1024 - body["reserved_mib"]
    assert body["default_memory_mib"] == 128
    assert body["default_version"] == 1

    resp = await client.get(f"/reservations/{body['reservation_id']}")
    assert resp.status_code == 200
    assert resp.json()["released"] is False


@pytest.mark.asyncio
async def test_quota_exceeded_rejects_whole_batch_and_changes_nothing(client: AsyncClient):
    before = (await client.get("/namespaces/team-b")).json()

    # First pod alone fits, second does not: the whole batch must be rejected.
    payload = {
        "namespace": "team-b",
        "pods": [
            {"containers": [{"name": "c1", "resources": {"requests": {"memory": 100}}}]},
            {"containers": [{"name": "c1", "resources": {"requests": {"memory": 900}}}]},
        ],
    }
    resp = await client.post("/reservations", json=payload)
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["error"] == "quota_exceeded"
    assert detail["requested_mib"] == 1000
    assert detail["remaining_mib"] == 512

    after = (await client.get("/namespaces/team-b")).json()
    assert after == before


@pytest.mark.asyncio
async def test_release_is_idempotent_and_restores_quota(client: AsyncClient):
    resp = await client.post(
        "/reservations",
        json={
            "namespace": "team-b",
            "pods": [
                {"containers": [{"name": "c1", "resources": {"requests": {"memory": 200}}}]},
            ],
        },
    )
    rid = resp.json()["reservation_id"]

    first = await client.post(f"/reservations/{rid}/release")
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["released_mib"] == 200
    assert first_body["already_released"] is False
    assert first_body["remaining_mib"] == 512

    second = await client.post(f"/reservations/{rid}/release")
    assert second.status_code == 200
    second_body = second.json()
    assert second_body["released_mib"] == 0
    assert second_body["already_released"] is True
    assert second_body["remaining_mib"] == 512

    detail = (await client.get(f"/reservations/{rid}")).json()
    assert detail["released"] is True


@pytest.mark.asyncio
async def test_default_update_versions_and_applies_to_future_batches(client: AsyncClient):
    resp = await client.put(
        "/namespaces/team-a/default-memory",
        json={"defaultMemoryMiB": 256},
    )
    assert resp.status_code == 200
    assert resp.json()["default_memory_mib"] == 256
    assert resp.json()["default_version"] == 2

    # A pod without explicit requests now costs 256 MiB under version 2.
    resp = await client.post(
        "/reservations",
        json={"namespace": "team-a", "pods": [{"containers": [{"name": "c1"}]}]},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["reserved_mib"] == 256
    assert body["default_version"] == 2
    assert body["default_memory_mib"] == 256


@pytest.mark.asyncio
async def test_default_change_mid_batch_prices_all_pods_with_one_version():
    store = ReservationStore({"ns": (10_000, 100)})
    pods = [PodSpec.model_validate({"containers": [{"name": "c"}]}) for _ in range(5)]

    async def flip_default() -> None:
        # Give reserve() a chance to enter its lock first.
        await asyncio.sleep(0.01)
        await store.update_default("ns", 200)

    async def reserve() -> int:
        reservation = await store.reserve("ns", pods)
        return reservation.reserved_mib

    reserved, _ = await asyncio.gather(reserve(), flip_default())
    # The batch is priced with exactly one default version: either all 100
    # or all 200, never a mix.
    assert reserved in (500, 1000)


@pytest.mark.asyncio
async def test_concurrent_batches_are_all_or_nothing(client: AsyncClient):
    # team-b quota = 512 MiB, default 64 MiB. Each batch requests 300 MiB,
    # so exactly one of two concurrent batches may succeed.
    payload = {
        "namespace": "team-b",
        "pods": [
            {
                "containers": [
                    {"name": "c1", "resources": {"requests": {"memory": 300}}}
                ]
            }
        ],
    }

    async def submit():
        return await client.post("/reservations", json=payload)

    results = await asyncio.gather(submit(), submit())
    statuses = sorted(r.status_code for r in results)
    assert statuses == [201, 409]

    status = (await client.get("/namespaces/team-b")).json()
    assert status["used_mib"] == 300
    assert status["active_reservations"] == 1


@pytest.mark.asyncio
async def test_other_namespace_not_blocked_when_one_is_contended():
    store = ReservationStore({"a": (100, 50), "b": (100, 50)})
    started = asyncio.Event()

    async def hold_a():
        async with store._state("a").lock:  # noqa: SLF001 - deliberate contention
            started.set()
            await asyncio.sleep(0.1)

    async def reserve_b():
        await started.wait()
        return await store.reserve(
            "b", [PodSpec.model_validate({"containers": [{"name": "c"}]})]
        )

    _, reservation = await asyncio.gather(hold_a(), reserve_b())
    assert reservation.namespace == "b"
    assert reservation.reserved_mib == 50


@pytest.mark.asyncio
async def test_unknown_namespace_and_reservation_return_404(client: AsyncClient):
    resp = await client.post(
        "/reservations",
        json={
            "namespace": "ghost",
            "pods": [{"containers": [{"name": "c1"}]}],
        },
    )
    assert resp.status_code == 404

    resp = await client.post("/reservations/nonexistent/release")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_validation_errors(client: AsyncClient):
    # Empty batch.
    resp = await client.post("/reservations", json={"namespace": "team-a", "pods": []})
    assert resp.status_code == 422

    # Pod without application containers.
    resp = await client.post(
        "/reservations",
        json={"namespace": "team-a", "pods": [{"containers": []}]},
    )
    assert resp.status_code == 422

    # Negative / malformed memory.
    resp = await client.post(
        "/reservations",
        json={
            "namespace": "team-a",
            "pods": [
                {
                    "containers": [
                        {"name": "c1", "resources": {"requests": {"memory": -5}}}
                    ]
                }
            ],
        },
    )
    assert resp.status_code == 422

    resp = await client.post(
        "/reservations",
        json={
            "namespace": "team-a",
            "pods": [
                {
                    "containers": [
                        {"name": "c1", "resources": {"requests": {"memory": "8Gi"}}}
                    ]
                }
            ],
        },
    )
    assert resp.status_code == 422

    # Default memory cannot be negative.
    resp = await client.put(
        "/namespaces/team-a/default-memory", json={"defaultMemoryMiB": -1}
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_store_raises_quota_error_directly():
    store = ReservationStore({"ns": (100, 50)})
    pod = PodSpec.model_validate(
        {"containers": [{"name": "c", "resources": {"requests": {"memory": 101}}}]},
    )
    with pytest.raises(QuotaExceededError):
        await store.reserve("ns", [pod])
    assert (await store.get_namespace_status("ns")).used_mib == 0
