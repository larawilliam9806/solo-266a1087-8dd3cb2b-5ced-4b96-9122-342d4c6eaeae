"""In-memory reservation store with per-namespace async locking."""
from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field

from .models import PodSpec

# Number of pods priced between two ``await`` checkpoints. Pricing runs outside
# the namespace lock; yielding every chunk keeps the event loop responsive so a
# large batch cannot starve releases or other namespaces.
_PRICING_CHUNK_SIZE = 256


async def _price_batch(
    pods: list[PodSpec], default_mib: int, chunk_size: int = _PRICING_CHUNK_SIZE
) -> list[int]:
    """Price every pod with a single default value, yielding between chunks."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")
    pod_usages: list[int] = []
    for start in range(0, len(pods), chunk_size):
        pod_usages.extend(
            pod.usage_mib(default_mib) for pod in pods[start : start + chunk_size]
        )
        if start + chunk_size < len(pods):
            await asyncio.sleep(0)
    return pod_usages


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
    # Balance snapshot captured in the same critical section as the commit, so
    # the reservation response never mixes a batch with a later namespace state.
    quota_mib: int = 0
    remaining_mib_after: int = 0
    # Snapshot of every pod's computed usage (MiB), for later inspection.
    pod_usages_mib: list[int] = field(default_factory=list)


@dataclass(frozen=True)
class ReleaseOutcome:
    """Result of a release, snapshotted under the namespace lock."""

    reservation: Reservation
    released_mib: int
    remaining_mib: int
    already_released: bool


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
        self,
        namespace: str,
        pods: list[PodSpec],
        *,
        chunk_size: int = _PRICING_CHUNK_SIZE,
        max_out_of_lock_attempts: int = 3,
    ) -> Reservation:
        """Reserve one whole batch atomically or reject it entirely.

        Pricing runs *outside* the namespace lock and yields to the event loop
        between chunks, so a release in the same namespace or a reservation in
        another namespace is never held up by a large batch. The short critical
        section only re-checks that the default version used for pricing is
        still current and adjudicates against the then-current balance. If the
        default changed while pricing, the batch is re-priced and retried, so a
        committed batch is always priced with exactly one default version.
        After a few retries (a default toggle storm) pricing falls back to
        inside the lock so the batch cannot be starved indefinitely.
        """
        state = self._state(namespace)
        for _ in range(max_out_of_lock_attempts):
            # No ``await`` between these reads, so they observe one consistent
            # version even though updates take the lock.
            default_mib = state.default_memory_mib
            default_version = state.default_version
            pod_usages = await _price_batch(pods, default_mib, chunk_size)
            async with state.lock:
                if state.default_version != default_version:
                    # Default updated while we were pricing outside the lock;
                    # retry with the new version instead of committing a mix.
                    continue
                return self._commit_locked(state, pods, pod_usages, default_mib, default_version)

        # Contended by constant default changes: price under the lock instead.
        async with state.lock:
            default_mib = state.default_memory_mib
            default_version = state.default_version
            pod_usages = await _price_batch(pods, default_mib, chunk_size)
            return self._commit_locked(state, pods, pod_usages, default_mib, default_version)

    def _commit_locked(
        self,
        state: _NamespaceState,
        pods: list[PodSpec],
        pod_usages: list[int],
        default_mib: int,
        default_version: int,
    ) -> Reservation:
        """Adjudicate and record a priced batch. Caller must hold the lock."""
        total = sum(pod_usages)
        remaining = state.quota_mib - state.used_mib
        if total > remaining:
            raise QuotaExceededError(
                state.name,
                requested=total,
                remaining=remaining,
                quota=state.quota_mib,
            )
        reservation_id = uuid.uuid4().hex
        reservation = Reservation(
            reservation_id=reservation_id,
            namespace=state.name,
            pod_count=len(pods),
            reserved_mib=total,
            default_memory_mib=default_mib,
            default_version=default_version,
            quota_mib=state.quota_mib,
            remaining_mib_after=remaining - total,
            pod_usages_mib=pod_usages,
        )
        state.used_mib += total
        state.reservations[reservation_id] = reservation
        self._reservation_index[reservation_id] = state.name
        return reservation

    async def release(self, reservation_id: str) -> ReleaseOutcome | None:
        """Return a reservation's quota. Idempotent: double release is a no-op.

        Both the mutation and the reported balance are produced under the same
        namespace lock, so the response always reflects this release.
        """
        namespace = self._reservation_index.get(reservation_id)
        if namespace is None:
            return None
        state = self._state(namespace)
        async with state.lock:
            reservation = state.reservations.get(reservation_id)
            already_released = reservation is None or reservation.released
            released_mib = 0
            if reservation is not None and not reservation.released:
                state.used_mib -= reservation.reserved_mib
                reservation.released = True
                released_mib = reservation.reserved_mib
            return ReleaseOutcome(
                reservation=reservation,
                released_mib=released_mib,
                remaining_mib=state.quota_mib - state.used_mib,
                already_released=already_released,
            )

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
