"""The outcome of query optimization: which subtrees Spark computes ahead of the UDF."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesExpression,
    TimeSeriesSelector,
)

from .codecs import codec_for
from .contract import Shape
from .pushdown import FACTOR_COL, RAW_VARIANT, VARIANTS_COL, Pushdown, PushdownRule
from .sync import FEEDS_COL, SyncLayout, build_tree, with_raw_fallback


@dataclass(frozen=True, eq=False)
class PushedNode:
    """A pushed-down node as the UDF receives it.

    Pickled with the selections, so :attr:`node` and :attr:`selectors` (the selectors
    the rule computes from) are the objects inside them; the UDF finds the node by
    identity.  :attr:`shape` is what the variant's rows are; its codec decodes them
    (:func:`~.codecs.codec_for`).  :attr:`converted` tells whether their values are unit
    converted already (:attr:`~.pushdown.Pushdown.values_converted`), so decoding does not
    convert them again.  With :attr:`any_channel` (a sync tree's inputs), the rows ship on
    the channel of the first of :attr:`selectors` present in a container, not on each.
    """

    node: TimeSeriesExpression
    variant: int
    shape: Shape
    selectors: tuple[TimeSeriesSelector, ...]
    converted: bool = False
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
            If a pushdown is neither a chain nor a sync chain (:attr:`Pushdown.links`):
            the pipeline cannot compute it.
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
            # A sync chain's other inputs ship nothing for it: their channels feed the sync pass.
            for selector in pushdown.consumed:
                variants_by_selector.setdefault(selector.selector_id, [])
            if id(node) not in by_node:
                by_node[id(node)] = (pushdown, variant)
                sync = pushdown.chain is None
                pushed_nodes.append(
                    PushedNode(
                        node,
                        variant,
                        pushdown.contract.emits,
                        _input_selectors(pushdown) if sync else (pushdown.selector,),
                        converted=pushdown.values_converted,
                        any_channel=sync,
                    )
                )
        return PushdownPlan(
            variant_ids=variant_ids,
            pushdowns_by_variant=pushdowns_by_variant,
            variants_by_selector={sid: tuple(v) for sid, v in variants_by_selector.items()},
            raw_selector_ids=frozenset(selector_ids) - variants_by_selector.keys(),
            pushed_nodes=tuple(pushed_nodes),
            _by_node=by_node,
        )

    @cached_property
    def sync_layout(self) -> SyncLayout:
        """The plan's sync trees, and the variants they absorb (:class:`~.sync.SyncLayout`)."""
        return SyncLayout(self.pushdowns_by_variant, self.variants_by_selector)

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
        for all variants of its group (:func:`producer_groups`).  Sync chains and the
        variants the sync pass absorbs (:attr:`sync_layout`) are in no group.

        Raises
        ------
        ValueError
            If two different rules share a name: their pipeline columns would
            collide.
        """
        absorbed = self.sync_layout.absorbed
        return producer_groups(
            {vid: p for vid, p in self.pushdowns_by_variant.items() if vid not in absorbed}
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

    def variants_frame(
        self,
        channels: DataFrame,
        container_col: str,
        channel_col: str,
        factor: Column | None = None,
    ) -> DataFrame:
        """The variants frame of :func:`~.pipeline.apply_pushdowns`, one row per matched channel.

        *channels* has the key columns and the channel's ``selector_ids``.  Each row holds the
        variants the channel ships (:meth:`channel_variants`), its unit-conversion *factor*
        (:data:`~.pushdown.FACTOR_COL`) if given and, with sync trees, what it feeds
        (:data:`~.sync.FEEDS_COL`).  Where a selector is not pushed down, a container's sync
        trees may be served from raw rows (:func:`~.sync.with_raw_fallback`).
        """
        columns = [
            container_col,
            channel_col,
            self.channel_variants(F.col("selector_ids")).alias(VARIANTS_COL),
            *([] if factor is None else [factor.alias(FACTOR_COL)]),
        ]
        layout = self.sync_layout
        if layout.is_empty:
            return channels.select(*columns)
        ids = PushdownPlan.channel_selector_ids(F.col("selector_ids"))
        variants = channels.select(*columns, layout.channel_feeds(ids).alias(FEEDS_COL))
        # Only a selector that is not pushed down makes a channel ship its raw rows.
        return with_raw_fallback(variants, container_col) if self.raw_selector_ids else variants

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


def _input_selectors(pushdown: Pushdown) -> tuple[TimeSeriesSelector, ...]:
    """The distinct selectors of a sync chain's leaves, in role order: its rows ship on the
    channel of the first one present (:class:`~.sync_pass.SyncPass`)."""
    built = build_tree(pushdown.sync_base)
    leaves = pushdown.sync_base.sources if built is None else built[1]
    selectors: dict[int, TimeSeriesSelector] = {}
    for leaf in leaves:
        selectors.setdefault(leaf.selector.selector_id, leaf.selector)
    return tuple(selectors.values())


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
