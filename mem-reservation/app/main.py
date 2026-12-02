"""FastAPI application: memory reservation rehearsal for batch Pod releases."""
from __future__ import annotations

from fastapi import FastAPI, HTTPException

from .models import (
    DefaultMemoryRequest,
    NamespaceStatus,
    ReleaseResponse,
    ReservationDetail,
    ReservationResponse,
    ReserveRequest,
)
from .store import (
    QuotaExceededError,
    ReservationStore,
    UnknownNamespaceError,
)

# Two built-in namespaces: name -> (quota MiB, default request MiB).
BUILTIN_NAMESPACES: dict[str, tuple[int, int]] = {
    "team-a": (1024, 128),
    "team-b": (512, 64),
}


def create_app(store: ReservationStore | None = None) -> FastAPI:
    app = FastAPI(
        title="Memory Reservation Rehearsal API",
        version="1.0.0",
        description=(
            "Reserve integer-MiB memory for batches of Pod manifests before a "
            "real Kubernetes rollout, so quota shortfalls are detected up front."
        ),
    )
    app.state.store = store or ReservationStore(BUILTIN_NAMESPACES)

    def _status_payload(state) -> NamespaceStatus:
        active = sum(1 for r in state.reservations.values() if not r.released)
        return NamespaceStatus(
            namespace=state.name,
            quota_mib=state.quota_mib,
            used_mib=state.used_mib,
            remaining_mib=state.quota_mib - state.used_mib,
            default_memory_mib=state.default_memory_mib,
            default_version=state.default_version,
            active_reservations=active,
        )

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/namespaces", response_model=list[NamespaceStatus])
    async def list_namespaces() -> list[NamespaceStatus]:
        store = app.state.store
        return [
            _status_payload(await store.get_namespace_status(name))
            for name in store.list_namespaces()
        ]

    @app.get("/namespaces/{namespace}", response_model=NamespaceStatus)
    async def get_namespace(namespace: str) -> NamespaceStatus:
        try:
            state = await app.state.store.get_namespace_status(namespace)
        except UnknownNamespaceError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return _status_payload(state)

    @app.put("/namespaces/{namespace}/default-memory", response_model=NamespaceStatus)
    async def update_default(namespace: str, body: DefaultMemoryRequest) -> NamespaceStatus:
        try:
            state = await app.state.store.update_default(
                namespace, body.default_memory_mib
            )
        except UnknownNamespaceError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return _status_payload(state)

    @app.post("/reservations", response_model=ReservationResponse, status_code=201)
    async def create_reservation(body: ReserveRequest) -> ReservationResponse:
        try:
            reservation = await app.state.store.reserve(body.namespace, body.pods)
            state = await app.state.store.get_namespace_status(body.namespace)
        except UnknownNamespaceError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except QuotaExceededError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "quota_exceeded",
                    "namespace": exc.namespace,
                    "requested_mib": exc.requested,
                    "remaining_mib": exc.remaining,
                    "quota_mib": exc.quota,
                },
            ) from exc
        return ReservationResponse(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            pod_count=reservation.pod_count,
            reserved_mib=reservation.reserved_mib,
            quota_mib=state.quota_mib,
            remaining_mib=state.quota_mib - state.used_mib,
            default_memory_mib=reservation.default_memory_mib,
            default_version=reservation.default_version,
        )

    @app.post("/reservations/{reservation_id}/release", response_model=ReleaseResponse)
    async def release_reservation(reservation_id: str) -> ReleaseResponse:
        store = app.state.store
        existing = await store.get_reservation(reservation_id)
        if existing is None:
            raise HTTPException(
                status_code=404,
                detail=f"reservation {reservation_id!r} not found",
            )
        already = existing.released
        reservation = await store.release(reservation_id)
        state = await store.get_namespace_status(reservation.namespace)
        return ReleaseResponse(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            released_mib=0 if already else reservation.reserved_mib,
            remaining_mib=state.quota_mib - state.used_mib,
            already_released=already,
        )

    @app.get("/reservations/{reservation_id}", response_model=ReservationDetail)
    async def get_reservation(reservation_id: str) -> ReservationDetail:
        reservation = await app.state.store.get_reservation(reservation_id)
        if reservation is None:
            raise HTTPException(
                status_code=404,
                detail=f"reservation {reservation_id!r} not found",
            )
        return ReservationDetail(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            pod_count=reservation.pod_count,
            reserved_mib=reservation.reserved_mib,
            default_memory_mib=reservation.default_memory_mib,
            default_version=reservation.default_version,
            released=reservation.released,
        )

    return app


app = create_app()
