"""FastAPI application: memory reservation rehearsal for batch Pod releases."""
from __future__ import annotations

import json

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool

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


async def _parse_reserve_request(request: Request) -> ReserveRequest:
    """Decode and validate a reservation body off the event loop.

    A large batch can take seconds to JSON-decode and validate. Doing that in a
    worker thread keeps the event loop free, so releases and reservations in
    other namespaces are served while the batch is still being parsed.
    """
    raw = await request.body()

    def _validate() -> ReserveRequest:
        if not raw:
            raise ValidationError.from_exception_data(
                "ReserveRequest",
                [
                    {
                        "type": "missing",
                        "loc": ("body",),
                        "input": None,
                        "msg": "request body is required",
                    }
                ],
            )
        return ReserveRequest.model_validate_json(raw)

    try:
        return await run_in_threadpool(_validate)
    except json.JSONDecodeError as exc:
        raise RequestValidationError(
            [
                {
                    "type": "json_invalid",
                    "loc": ("body", exc.pos),
                    "msg": "JSON decode error",
                    "input": {},
                    "ctx": {"error": exc.msg},
                }
            ]
        ) from exc
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc


def _install_openapi_body_schema(app: FastAPI) -> None:
    """Publish ``ReserveRequest`` in OpenAPI.

    ``/reservations`` reads the raw request to validate off the event loop, so
    FastAPI no longer discovers the body model on its own. Add the component
    schema and point the request body at it, keeping ``/docs`` usable.
    """
    original_openapi = app.openapi

    def openapi() -> dict:
        schema = original_openapi()
        components = schema.setdefault("components", {}).setdefault("schemas", {})
        components["ReserveRequest"] = ReserveRequest.model_json_schema(
            ref_template="#/components/schemas/{model}"
        )
        return schema

    app.openapi = openapi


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
    _install_openapi_body_schema(app)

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

    @app.post(
        "/reservations",
        response_model=ReservationResponse,
        status_code=201,
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {
                    "application/json": {
                        "schema": {
                            "$ref": "#/components/schemas/ReserveRequest"
                        }
                    }
                },
            }
        },
    )
    async def create_reservation(request: Request) -> ReservationResponse:
        # The body is parsed off the event loop (see _parse_reserve_request);
        # only then is the short, lock-protected adjudication entered.
        body = await _parse_reserve_request(request)
        try:
            reservation = await app.state.store.reserve(body.namespace, body.pods)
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
        # Values come from the same adjudication that committed the batch, not
        # from a separate status read that another request could have changed.
        return ReservationResponse(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            pod_count=reservation.pod_count,
            reserved_mib=reservation.reserved_mib,
            quota_mib=reservation.quota_mib,
            remaining_mib=reservation.remaining_mib_after,
            default_memory_mib=reservation.default_memory_mib,
            default_version=reservation.default_version,
        )

    @app.post("/reservations/{reservation_id}/release", response_model=ReleaseResponse)
    async def release_reservation(reservation_id: str) -> ReleaseResponse:
        store = app.state.store
        outcome = await store.release(reservation_id)
        if outcome is None or outcome.reservation is None:
            raise HTTPException(
                status_code=404,
                detail=f"reservation {reservation_id!r} not found",
            )
        reservation = outcome.reservation
        return ReleaseResponse(
            reservation_id=reservation.reservation_id,
            namespace=reservation.namespace,
            released_mib=outcome.released_mib,
            remaining_mib=outcome.remaining_mib,
            already_released=outcome.already_released,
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
