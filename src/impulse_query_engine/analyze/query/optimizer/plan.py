"""The outcome of query optimization: which subtrees Spark computes ahead of the UDF."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import Column

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesExpression,
    TimeSeriesSelector,
)

from .codecs import codec_for
from .contract import Shape
from .pushdown import RAW_VARIANT, Pushdown, PushdownRule


@dataclass(frozen=True, eq=False)
class PushedNode:
    """A pushed-down node as the UDF receives it.

    Pickled with the selections, so :attr:`node` and :attr:`selectors` (the selectors
    the rule computes from) are the objects inside them; the UDF finds the node by
    identity.  :attr:`shape` is what the variant's rows are; its codec decodes them
    (:func:`~.codecs.codec_for`).  :attr:`converted` tells whether their values are unit
    converted already (:attr:`~.pushdown.Pushdown.values_converted`), so decoding does not
    convert them again.
    """

    node: TimeSeriesExpression
    variant: int
    shape: Shape
    selectors: tuple[TimeSeriesSelector, ...]
    converted: bool = False
    #: The rows ship on the channel of the first of :attr:`selectors` present in a container
    #: (a sync node's inputs), not on every selector's channel.
    any_channel: bool = False


@dataclass(frozen=True, eq=False)
class ProducerGroup:
    """The variants computed from one producer, in one pass over a copy of its samples.

    Chains with the same producer (the first link, by :attr:`Pushdown.variant_key`)
    differ only in the row-local steps above it: e.g. ``rpm.resample(1e6)``,
    ``rpm.resample(1e6) > 4000`` and ``rpm.resample(1e6) <= 900``.

    Attributes
    ----------
    id : int
        Tags the group's copy of the samples during the pass: the smallest of its
        variant ids.
    producer : Pushdown
        The first link of the variants' chains; the pass runs its rule's hooks.
    variants : Mapping[int, Pushdown]
        The chains on the producer, by variant id.
    """

    id: int
    producer: Pushdown
    variants: Mapping[int, Pushdown]

    @property
    def rule(self) -> PushdownRule:
        """The producer's rule."""
        return self.producer.rule


def producer_groups(pushdowns: Mapping[int, Pushdown]) -> list[ProducerGroup]:
    """The variants *pushdowns* grouped by their producer, in variant order.

    Raises
    ------
    ValueError
        If two different rules share a name: their producers would be mistaken for
        one, and their pipeline columns would collide.
    """
    groups: dict[tuple, tuple[Pushdown, dict[int, Pushdown]]] = {}
    rules: dict[str, PushdownRule] = {}
    for variant, pushdown in sorted(pushdowns.items()):
        if pushdown.chain is None:
            # Sync chains are computed by the sync pass.
            continue
        producer = pushdown.chain[0]
        if rules.setdefault(producer.rule.name, producer.rule) is not producer.rule:
            raise ValueError(f"two different pushdown rules are named {producer.rule.name!r}")
        groups.setdefault(producer.variant_key, (producer, {}))[1][variant] = pushdown
    return [
        ProducerGroup(min(variants), producer, variants) for producer, variants in groups.values()
    ]


@dataclass(frozen=True, eq=False)
class PushdownPlan:
    """Pushdowns selected for one solve call; the UDF receives only :attr:`pushed_nodes`.

    Variant ``0`` is the raw channel data; variants ``1..n`` are derived series,
    one per distinct :attr:`Pushdown.variant_key`.

    Parameters
    ----------
    variant_ids : Mapping[tuple, int]
        Variant key to variant id.
    pushdowns_by_variant : Mapping[int, Pushdown]
        Variant id to a representative pushdown (rule and parameters).
    variants_by_selector : Mapping[int, tuple of int]
        Selector id to the variant ids derived from it.
    raw_selector_ids : frozenset of int
        Selectors whose raw channel data is still required.
    pushed_nodes : tuple of PushedNode
        Each pushed-down node of the selections once; what the UDF receives.
    """

    variant_ids: Mapping[tuple, int] = field(default_factory=dict)
    pushdowns_by_variant: Mapping[int, Pushdown] = field(default_factory=dict)
    variants_by_selector: Mapping[int, tuple[int, ...]] = field(default_factory=dict)
    raw_selector_ids: frozenset[int] = frozenset()
    pushed_nodes: tuple[PushedNode, ...] = ()
    #: Variants computed only as inputs of sync nodes (stages), never shipped.
    internal_variants: frozenset[int] = frozenset()
    #: Stages: by variant, the variant whose rows it reads and its chain from there (re-rooted).
    stages: Mapping[int, tuple[int, Pushdown]] = field(default_factory=dict)
    # id(node) -> (pushdown, variant); the plan holds the nodes, so the ids stay valid.
    _by_node: Mapping[int, tuple[Pushdown, int]] = field(default_factory=dict, repr=False)

    @staticmethod
    def build(
        nodes: Iterable[tuple[TimeSeriesExpression, Pushdown]],
        selector_ids: Iterable[int],
    ) -> PushdownPlan:
        """Assign variant ids to the pushdowns of *nodes*, in discovery order.

        Parameters
        ----------
        nodes : Iterable of (TimeSeriesExpression, Pushdown)
            Accepted ``(node, pushdown)`` pairs; each pushdown's selector is pushed
            down entirely.  A repeated node is recorded once.
        selector_ids : Iterable[int]
            Ids of all selectors in the solve.

        Raises
        ------
        ValueError
            If a pushdown is not a chain (:attr:`Pushdown.chain`): the pipeline
            cannot compute a pushdown with several sources.
        """
        variant_ids: dict[tuple, int] = {}
        pushdowns_by_variant: dict[int, Pushdown] = {}
        variants_by_selector: dict[int, list[int]] = {}
        by_node: dict[int, tuple[Pushdown, int]] = {}
        pushed_nodes: list[PushedNode] = []
        for node, pushdown in nodes:
            if pushdown.links is None:
                raise ValueError(f"pushdown {pushdown.describe()} has several sources")
            key = pushdown.variant_key
            if key not in variant_ids:
                variant_ids[key] = len(variant_ids) + 1
                pushdowns_by_variant[variant_ids[key]] = pushdown
            variant = variant_ids[key]
            variants = variants_by_selector.setdefault(pushdown.selector.selector_id, [])
            if variant not in variants:
                variants.append(variant)
            # A sync chain's other inputs ship nothing: their channels feed the sync pass.
            for selector in pushdown.consumed:
                variants_by_selector.setdefault(selector.selector_id, [])
            if id(node) not in by_node:
                by_node[id(node)] = (pushdown, variant)
                selectors = (pushdown.selector,)
                base = pushdown.sync_base if pushdown.chain is None else None
                if base is not None:
                    from .sync import build_tree

                    _, roles = build_tree(base)
                    seen: dict[int, TimeSeriesSelector] = {}
                    for role in roles:
                        seen.setdefault(role.selector.selector_id, role.selector)
                    selectors = tuple(seen.values())
                pushed_nodes.append(
                    PushedNode(
                        node,
                        variant,
                        pushdown.contract.emits,
                        selectors,
                        converted=pushdown.values_converted,
                        any_channel=base is not None,
                    )
                )
        from .sync import build_tree, leaf_parts, stage_split

        shipped = set(pushdowns_by_variant)
        internal: set[int] = set()

        def register(pushdown: Pushdown) -> int:
            key = pushdown.variant_key
            if key not in variant_ids:
                variant_ids[key] = len(variant_ids) + 1
                pushdowns_by_variant[variant_ids[key]] = pushdown
            vid = variant_ids[key]
            if vid not in shipped:
                internal.add(vid)
            variants = variants_by_selector.setdefault(pushdown.selector.selector_id, [])
            if vid not in variants:
                variants.append(vid)
            return vid

        # Stages over other pushdowns' rows: their lower parts are internal variants.
        stages: dict[int, tuple[int, Pushdown]] = {}
        for vid, pushdown in list(pushdowns_by_variant.items()):
            split = stage_split(pushdown)
            if split is not None:
                stages[vid] = (register(split[0]), split[1])
        # The prefixes of sync leaves computed by the ordered pass (internal variants).
        for vid, pushdown in list(pushdowns_by_variant.items()):
            if vid in stages or pushdown.chain is not None or pushdown.sync_base is None:
                continue
            _, roles = build_tree(pushdown.sync_base)
            for role in roles:
                prefix, _ = leaf_parts(role)
                if prefix is not None:
                    register(prefix)
        return PushdownPlan(
            internal_variants=frozenset(internal),
            stages=stages,
            variant_ids=variant_ids,
            pushdowns_by_variant=pushdowns_by_variant,
            variants_by_selector={sid: tuple(v) for sid, v in variants_by_selector.items()},
            raw_selector_ids=frozenset(selector_ids) - variants_by_selector.keys(),
            pushed_nodes=tuple(pushed_nodes),
            _by_node=by_node,
        )

    @property
    def sync_layout(self):
        """The plan's sync trees (:class:`~.sync.SyncLayout`)."""
        from .sync import SyncLayout

        layout = self.__dict__.get("_sync_layout")
        if layout is None:
            first = {v: p for v, p in self.pushdowns_by_variant.items() if v not in self.stages}
            layout = SyncLayout(first).with_sources(self.variant_ids)
            object.__setattr__(self, "_sync_layout", layout)
        return layout

    @property
    def is_empty(self) -> bool:
        """``True`` when nothing is pushed down."""
        return not self.variant_ids

    @property
    def pushed_selector_ids(self) -> frozenset[int]:
        """Selectors whose raw channel data is replaced by derived variants."""
        return frozenset(self.variants_by_selector)

    def producer_groups(self) -> list[ProducerGroup]:
        """Group the variants by their producer (a chain's first link).

        The pipeline runs each producer once, on one copy of a channel's samples,
        for all variants of its group (:func:`producer_groups`).

        Raises
        ------
        ValueError
            If two different rules share a name: their pipeline columns would
            collide.
        """
        absorbed = self.sync_layout.absorbed
        return producer_groups(
            {
                v: p
                for v, p in self.pushdowns_by_variant.items()
                if v not in self.stages and v not in absorbed
            }
        )

    def variant_of(self, node: TimeSeriesExpression) -> tuple[Pushdown, int] | None:
        """``(pushdown, variant)`` if the node object *node* is pushed down, else ``None``.

        Matched by identity, not structure.
        """
        return self._by_node.get(id(node))

    def native_targets(
        self, selections: Iterable[Any]
    ) -> dict[int, dict[int, list[tuple[int, bool]]]] | None:
        """Sources of calculated channels that are pushed down as a whole.

        Parameters
        ----------
        selections : Iterable
            The selections of a ``solve_calculated_channels`` call.

        Returns
        -------
        dict or None
            ``{variant: {selector_id: [(channel_id, converts), ...]}}``: the
            calculated channels (by output ``channel_id``) whose rows are the
            given variant's rows of the channel resolved for ``selector_id``;
            ``converts`` tells whether the rows still need the alias conversion
            (an aliased selector whose values Spark has not converted).
            ``None`` unless every selection is a ``CalculatedChannel`` whose
            whole expression is a pushdown whose rows are the channel's rows
            (:attr:`~.codecs.ShapeCodec.channel_rows`) without the finishing pass
            (:attr:`Pushdown.finishes`).
        """
        from impulse_query_engine.analyze.query.channels.calculated_channel import (
            CalculatedChannel,
        )

        selections = list(selections)
        if not selections:
            return None
        targets: dict[int, dict[int, list[tuple[int, bool]]]] = {}
        for selection in selections:
            if not isinstance(selection, CalculatedChannel):
                return None
            hit = self.variant_of(selection.expr)
            if hit is None or not _has_channel_rows(hit[0]):
                return None
            pushdown, variant = hit
            by_selector = targets.setdefault(variant, {})
            converts = pushdown.selector.uses_alias and not pushdown.values_converted
            by_selector.setdefault(pushdown.selector.selector_id, []).append(
                (selection.channel_id, converts)
            )
        return targets

    def native_selections(self, selections: Iterable[Any]) -> list[tuple[Pushdown, int]] | None:
        """The pushdowns computing the selections of a ``solve`` call, if Spark can produce them.

        Parameters
        ----------
        selections : Iterable
            The selections of a ``solve`` call.

        Returns
        -------
        list or None
            ``(pushdown, variant)`` per selection, in order: each selection is a
            pushed-down node as a whole whose shape has a native value
            (:attr:`~.codecs.ShapeCodec.native_value`).  ``None`` unless every selection
            is such a node.
        """
        hits = [self.variant_of(selection) for selection in selections]
        if not hits or any(h is None or not _has_native_value(h[0]) for h in hits):
            return None
        return hits

    def channel_variants(self, selector_ids: Column) -> Column:
        """Variant ids a matched channel ships, given its ``selector_ids`` array.

        A channel ships only its raw data (``[0]``) unless every one of its
        selectors is pushed down; then it ships the derived variants instead.
        """
        ids = PushdownPlan.channel_selector_ids(selector_ids)
        pushed = sorted(self.variants_by_selector)
        needs_raw = F.exists(ids, lambda sid: ~sid.isin(pushed)) | (F.size(ids) == 0)
        mapping = F.create_map(
            *[
                item
                for sid in pushed
                for item in (
                    F.lit(sid).cast("long"),
                    F.array(*[F.lit(v) for v in self.variants_by_selector[sid]]),
                )
            ]
        )
        no_variants = F.array().cast("array<int>")
        derived = F.array_distinct(
            F.flatten(
                F.transform(
                    ids, lambda sid: F.coalesce(F.try_element_at(mapping, sid), no_variants)
                )
            )
        )
        return F.when(F.coalesce(needs_raw, F.lit(True)), F.array(F.lit(RAW_VARIANT))).otherwise(
            derived
        )

    @staticmethod
    def channel_selector_ids(selector_ids: Column | str) -> Column:
        """A matched channel's distinct, non-null ``selector_ids``, as ``long``.

        Variant tagging (:meth:`channel_variants`) and the native calculated-channel
        rows both read a channel's selectors through this, so they agree on which
        selectors it carries.
        """
        return F.array_distinct(
            F.filter(
                F.transform(selector_ids, lambda sid: sid.cast("long")),
                lambda sid: sid.isNotNull(),
            )
        )

    def describe(self) -> str:
        """One-line summary of the plan for logging."""
        variants = ", ".join(
            f"{vid}={pushdown.describe()}" for vid, pushdown in self.pushdowns_by_variant.items()
        )
        return (
            f"variants [{variants}]; pushed selectors {sorted(self.pushed_selector_ids)}; "
            f"raw selectors {sorted(self.raw_selector_ids)}"
        )


def _has_channel_rows(pushdown: Pushdown) -> bool:
    """Whether *pushdown*'s rows are a calculated channel's rows as the pass ships them."""
    codec = codec_for(pushdown.contract.emits)
    # The native calculated-channel rows skip the finishing pass.
    return codec is not None and codec.channel_rows and not pushdown.finishes


def _has_native_value(pushdown: Pushdown) -> bool:
    """Whether Spark builds the ``solve()`` value of *pushdown*'s shape."""
    codec = codec_for(pushdown.contract.emits)
    return codec is not None and codec.native_value is not None


def _grouped(
    pushdowns: Mapping[int, Pushdown], rule_of: Callable[[Pushdown], PushdownRule]
) -> list[tuple[PushdownRule, dict[int, Pushdown]]]:
    """The variants of *pushdowns* grouped by ``rule_of(pushdown)``, in variant order."""
    groups: dict[str, tuple[PushdownRule, dict[int, Pushdown]]] = {}
    for variant, pushdown in pushdowns.items():
        rule = rule_of(pushdown)
        group = groups.setdefault(rule.name, (rule, {}))
        if group[0] is not rule:
            raise ValueError(f"two different pushdown rules are named {rule.name!r}")
        group[1][variant] = pushdown
    return list(groups.values())
