"""The contract of a pushdown link: its phases and the shapes it reads and emits."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum


class Phase(Enum):
    """A pass of the pipeline a link runs in; the value is the phase's letter."""

    #: One row at a time, fused into the neighbouring pass.
    ROW = "R"
    #: The series in order, in the chunk pass.
    CHANNEL = "C"
    #: The rows of one chunk in series order, after the chunk pass.
    CHUNK = "L"
    #: Several inputs swept together in time order, on time slices shared by their channels.
    SYNC = "S"
    #: All rows of a series of one container in order, after the container repartition.
    CONTAINER = "K"
    #: One value per container.
    AGGREGATE = "A"


class Shape(Enum):
    """What the rows of a link are."""

    SAMPLES = "samples"
    INTERVALS = "intervals"
    POINTS = "points"
    SCALAR = "scalar"


_ORDER = {phase: i for i, phase in enumerate(Phase)}


@dataclass(frozen=True)
class LinkContract:
    """What a pushdown declares about itself as a link of a chain.

    Each phase runs one hook family of the rule: ``CHANNEL`` (and ``ROW`` of a chain's
    first link) the sample hooks, ``ROW`` on a source the step, ``CHUNK`` the sample
    hooks chunk by chunk, ``SYNC`` the sweep of the sync pass (:mod:`.sync`),
    ``CONTAINER`` the finishing hooks.

    Parameters
    ----------
    phases : tuple of Phase
        The phases the link runs in, in order.
    reads, emits : Shape
        The shape of the rows it reads, and of its rows after its last phase.
    keeps_order : bool
        Whether its rows keep the series order: chunk by chunk in the pass, over the
        series in the finishing pass.
    may_emit_nothing : bool
        Whether a series with samples may emit no rows; its channel then ships a
        presence row.
    keeps_row_count : bool
        Whether it emits exactly one row per row it reads (e.g. a scalar map).
    converted : bool
        Whether it computes on unit-converted values, as an aliased selector loads them; a
        direct selector's values are its raw values.
    """

    phases: tuple[Phase, ...]
    reads: Shape = Shape.SAMPLES
    emits: Shape = Shape.SAMPLES
    keeps_order: bool = False
    may_emit_nothing: bool = False
    keeps_row_count: bool = False
    converted: bool = False

    def __post_init__(self):
        ranks = [_ORDER[phase] for phase in self.phases]
        if not ranks or any(a >= b for a, b in zip(ranks, ranks[1:], strict=False)):
            raise ValueError(
                f"link phases must be in the order R, C, L, S, K, A: {self.letters!r}"
            )
        if Phase.CHUNK in self.phases:
            # Both run the sample hooks; rows merged chunk by chunk must be finished.
            if Phase.CHANNEL in self.phases:
                raise ValueError("a link runs its sample hooks in one of CHANNEL and CHUNK")
            if Phase.CONTAINER not in self.phases:
                raise ValueError("a link with a CHUNK phase needs a CONTAINER phase")
        if self.keeps_row_count and (self.may_emit_nothing or self.emits is not self.reads):
            raise ValueError("a link that keeps the row count emits one row of its shape per row")

    @property
    def letters(self) -> str:
        """The phases as their letters, e.g. ``"RLK"``."""
        return "".join(phase.value for phase in self.phases)


def shapes_match(links: Sequence[LinkContract]) -> bool:
    """Whether the first of *links* reads samples and each other one what its source emits."""
    reads = [link.reads for link in links]
    return reads == [Shape.SAMPLES, *(link.emits for link in links[:-1])]


def order_kept(links: Sequence[LinkContract]) -> bool:
    """Whether the links of *links* keep the series order where a later one relies on it.

    That is every link below a ``CHUNK`` phase, and every link of the finishing pass below a
    further ``CONTAINER`` phase: the finishing pass orders all its levels by the sort keys of
    the rows it starts from.
    """
    chunked = [i for i, link in enumerate(links) if Phase.CHUNK in link.phases]
    if chunked and not all(link.keeps_order for link in links[: chunked[-1]]):
        return False
    finishing = [i for i, link in enumerate(links) if Phase.CONTAINER in link.phases]
    return len(finishing) < 2 or all(
        link.keeps_order for link in links[finishing[0] : finishing[-1]]
    )
