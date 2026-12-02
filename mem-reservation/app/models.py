"""Pydantic models for the memory reservation rehearsal API.

Memory is reported as integer MiB. A request may be supplied either as a
plain integer (``128``) or as a Kubernetes-style string ending in ``Mi``
(``"128Mi"``). Both forms are normalised to ``int`` MiB.
"""
from __future__ import annotations

from typing import Annotated, Optional

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)


def parse_memory_mib(value: object) -> Optional[int]:
    """Parse a memory request into integer MiB.

    Accepted shapes:
      * ``None`` / missing -> ``None`` (caller applies the namespace default)
      * positive integer (e.g. ``128``) -> ``128``
      * ``"128Mi"`` -> ``128``
      * ``"0"`` / ``0`` -> ``0`` (explicitly no request)
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("memory request must be an integer MiB value, not a boolean")
    if isinstance(value, int):
        amount = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("memory request string must not be empty")
        if text.endswith("Mi"):
            text = text[:-2].strip()
        try:
            amount = int(text)
        except ValueError as exc:
            raise ValueError(
                f"invalid memory request {value!r}: expected integer MiB, e.g. 128 or '128Mi'"
            ) from exc
    elif isinstance(value, float) and value.is_integer():
        amount = int(value)
    else:
        raise ValueError(
            f"invalid memory request {value!r}: expected integer MiB, e.g. 128 or '128Mi'"
        )
    if amount < 0:
        raise ValueError("memory request must be >= 0 MiB")
    return amount


# A validated, always-present memory value (integer MiB, never None).
MemoryMiB = Annotated[int, Field(ge=0)]


class ResourceRequirements(BaseModel):
    """Subset of Kubernetes V1ResourceRequirements we care about."""

    model_config = ConfigDict(extra="ignore")

    requests: Optional[dict[str, object]] = None

    @field_validator("requests", mode="before")
    @classmethod
    def _normalise_requests(cls, value: object) -> Optional[dict[str, object]]:
        if value is None:
            return None
        if not isinstance(value, dict):
            raise ValueError("resources.requests must be an object")
        if "memory" not in value:
            return value
        value = dict(value)
        value["memory"] = parse_memory_mib(value["memory"])
        return value

    @property
    def memory_mib(self) -> Optional[int]:
        if not self.requests:
            return None
        memory = self.requests.get("memory")
        return None if memory is None else int(memory)


class ContainerSpec(BaseModel):
    """Application container or init container (memory-related fields only)."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    name: str
    resources: Optional[ResourceRequirements] = None

    def effective_memory_mib(self, default_mib: int) -> int:
        """Return the request, falling back to the namespace default."""
        requested = self.resources.memory_mib if self.resources else None
        return default_mib if requested is None else requested


class PodSpec(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    containers: list[ContainerSpec]
    init_containers: list[ContainerSpec] = Field(
        default_factory=list, alias="initContainers"
    )

    @model_validator(mode="after")
    def _require_containers(self) -> "PodSpec":
        if not self.containers:
            raise ValueError("pod must contain at least one application container")
        return self

    def usage_mib(self, default_mib: int) -> int:
        """Pod usage = max(sum of app container requests, max init request).

        Containers without an explicit request use ``default_mib``. With no
        init containers, the maximum over an empty set is treated as 0, so
        the usage is simply the sum of the application container requests.
        """
        app_sum = sum(
            container.effective_memory_mib(default_mib)
            for container in self.containers
        )
        init_max = max(
            (
                container.effective_memory_mib(default_mib)
                for container in self.init_containers
            ),
            default=0,
        )
        return max(app_sum, init_max)


class ReserveRequest(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    namespace: str = Field(min_length=1)
    pods: list[PodSpec] = Field(min_length=1)

    @field_validator("namespace")
    @classmethod
    def _strip_namespace(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("namespace must not be empty")
        return value


class DefaultMemoryRequest(BaseModel):
    default_memory_mib: Annotated[int, Field(ge=0, alias="defaultMemoryMiB")]

    model_config = ConfigDict(populate_by_name=True, extra="ignore")


class ReservationResponse(BaseModel):
    reservation_id: str
    namespace: str
    pod_count: int
    reserved_mib: int
    quota_mib: int
    remaining_mib: int
    default_memory_mib: int
    default_version: int


class ReleaseResponse(BaseModel):
    reservation_id: str
    namespace: str
    released_mib: int
    remaining_mib: int
    already_released: bool


class ReservationDetail(BaseModel):
    reservation_id: str
    namespace: str
    pod_count: int
    reserved_mib: int
    default_memory_mib: int
    default_version: int
    released: bool


class NamespaceStatus(BaseModel):
    namespace: str
    quota_mib: int
    used_mib: int
    remaining_mib: int
    default_memory_mib: int
    default_version: int
    active_reservations: int
