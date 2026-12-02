"""In-memory reservation store with per-namespace async locking."""
from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field

from .models import PodSpec


class QuotaExceededError(Exception):
    """Raised when a batch cannot fit inside the namespace quota."""

    def __init__(self, namespace: str, requested: int, remaining: int, quota: int):
        self.namespace = namespace
        self.requested = requested
        self.remaining = remaining
        self.quota = quota
        super().__init__(
            f"namespace {namespace!r} quota exceeded: "
            f"batch needs {requested} MiB but only {remaining} of {quota} MiB remains"
        )


class UnknownNamespaceError(Exception):
    def __init__(self, namespace: str):
        self.namespace = namespace
        super().__init__(f"unknown namespace {namespace!r}")


@dataclass
class Reservation:
    reservation_id: str
    namespace: str
    pod_count: int
    reserved_mib: int
    default_memory_mib: int
    default_version: int
    released: bool = False
    # Snapshot of every pod's computed usage (MiB), for later inspection.
    pod_usages_mib: list[int] = field(default_factory=list)


@dataclass
class _NamespaceState:
    name: str
    quota_mib: int
    default_memory_mib: int
    default_version: int = 1
    used_mib: int = 0
    reservations: dict[str, Reservation] = field(default_factory=dict)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class ReservationStore:
    """Holds namespaces, reservations and defaults in process memory.

    Each namespace has its own :class:`asyncio.Lock`, so a batch contending
    in one namespace never blocks reservations in another namespace.
    """

    def __init__(self, namespaces: dict[str, tuple[int, int]]):
        """``namespaces`` maps name -> (quota_mib, default_memory_mib)."""
        self._namespaces: dict[str, _NamespaceState] = {
            name: _NamespaceState(name=name, quota_mib=quota, default_memory_mib=default_mib)
            for name, (quota, default_mib) in namespaces.items()
        }
        # Global index so a release does not need the namespace in the request.
        self._reservation_index: dict[str, str] = {}

    def list_namespaces(self) -> list[str]:
        return sorted(self._namespaces)

    def _state(self, namespace: str) -> _NamespaceState:
        state = self._namespaces.get(namespace)
        if state is None:
            raise UnknownNamespaceError(namespace)
        return state

    async def reserve(
        self, namespace: str, pods: list[PodSpec]
    ) -> Reservation:
        """Reserve one whole batch atomically or reject it entirely.

        All pods are priced with the same version of the namespace default
        that is current while the namespace lock is held.
        """
        state = self._state(namespace)
        async with state.lock:
            default_mib = state.default_memory_mib
            default_version = state.default_version
            pod_usages = [pod.usage_mib(default_mib) for pod in pods]
            total = sum(pod_usages)
            remaining = state.quota_mib - state.used_mib
            if total > remaining:
                raise QuotaExceededError(
                    namespace, requested=total, remaining=remaining, quota=state.quota_mib
                )
            reservation_id = uuid.uuid4().hex
            reservation = Reservation(
                reservation_id=reservation_id,
                namespace=namespace,
                pod_count=len(pods),
                reserved_mib=total,
                default_memory_mib=default_mib,
                default_version=default_version,
                pod_usages_mib=pod_usages,
            )
            state.used_mib += total
            state.reservations[reservation_id] = reservation
            self._reservation_index[reservation_id] = namespace
            return reservation

    async def release(self, reservation_id: str) -> Reservation | None:
        """Return a reservation's quota. Idempotent: double release is a no-op."""
        namespace = self._reservation_index.get(reservation_id)
        if namespace is None:
            return None
        state = self._state(namespace)
        async with state.lock:
            reservation = state.reservations.get(reservation_id)
            if reservation is None or reservation.released:
                return reservation
            state.used_mib -= reservation.reserved_mib
            reservation.released = True
            return reservation

    async def update_default(self, namespace: str, default_memory_mib: int) -> _NamespaceState:
        """Adjust the namespace default; bumps the default version."""
        state = self._state(namespace)
        async with state.lock:
            state.default_memory_mib = default_memory_mib
            state.default_version += 1
            return state

    async def get_namespace_status(self, namespace: str) -> _NamespaceState:
        return self._state(namespace)

    async def get_reservation(self, reservation_id: str) -> Reservation | None:
        namespace = self._reservation_index.get(reservation_id)
        if namespace is None:
            return None
        state = self._state(namespace)
        return state.reservations.get(reservation_id)
