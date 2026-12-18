"""Rule-based optimizer choosing the subtrees Spark computes ahead of the pandas UDF."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from typing import Any

from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesExpression

from .codecs import codec_for
from .pipeline import computes
from .plan import PushdownPlan
from .pushdown import Pushdown, PushdownContext, PushdownRule, check_name
from .rules import (
    ConditionPushdownRule,
    DebouncePushdownRule,
    FilterPushdownRule,
    MapPushdownRule,
    MergeIntervalsPushdownRule,
    ResamplePushdownRule,
)
from .traversal import Classifier, discover


def default_rules() -> tuple[PushdownRule, ...]:
    """All built-in pushdown rules."""
    return (
        ResamplePushdownRule(),
        ConditionPushdownRule(),
        MapPushdownRule(),
        DebouncePushdownRule(),
        MergeIntervalsPushdownRule(),
        FilterPushdownRule(),
    )


class QueryOptimizer:
    """Plans which subtrees of a solve's selections are computed natively in Spark.

    Nodes are classified bottom-up (:class:`~.traversal.Classifier`), and the
    topmost classified nodes whose pushdown the channel data supports are the
    candidates; a node that is not supported leaves its operands as candidates.

    All selections of a solve share the raw data of their physical channels, so
    a subtree is pushed down only when **every** occurrence of its input selector,
    across all selections, sits inside a pushed-down subtree.  Then the raw rows
    of that selector are no longer needed and are replaced by the derived rows.
    Selectors used anywhere else keep their raw data, and their subtrees are
    evaluated in pandas as before.

    A pushdown that keeps the row count of its source (e.g. ``rpm * 2``,
    ``rpm.resample(1e6) * 2``) is pushed only where it adds no rows to what its selector
    ships to the pandas UDF (:attr:`~.pushdown.Pushdown.row_source`); otherwise the subtree below it is
    pushed instead, down to the raw rows.  A solve that runs without the UDF ships
    nothing to it and keeps all its pushdowns.

    Parameters
    ----------
    rules : Sequence[PushdownRule], optional
        Rules to apply, in priority order.  Defaults to :func:`default_rules`.
    disabled : Iterable[str], optional
        Names of rules in *rules* to leave out.  Default: none.

    Raises
    ------
    TypeError
        If *disabled* is a single string instead of a collection of names.
    ValueError
        If rule names are invalid or not unique, or a name in *disabled* is not a rule.
    """

    def __init__(self, rules: Sequence[PushdownRule] | None = None, disabled: Iterable[str] = ()):
        rules = tuple(rules) if rules is not None else default_rules()
        names = [check_name("rule", rule.name) for rule in rules]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(f"pushdown rule names must be unique: {duplicates}")
        #: Names of the rules left out.
        self.disabled: frozenset[str] = self.check_disabled(disabled, rules)
        self.rules: tuple[PushdownRule, ...] = tuple(
            rule for rule in rules if rule.name not in self.disabled
        )

    @staticmethod
    def check_disabled(
        disabled: Iterable[str], rules: Sequence[PushdownRule] | None = None
    ) -> frozenset[str]:
        """The *disabled* rule names, checked against *rules* (default: :func:`default_rules`).

        Raises
        ------
        TypeError
            If *disabled* is a single string instead of a collection of names.
        ValueError
            If a name in *disabled* is not one of the rules.
        """
        if isinstance(disabled, str):
            raise TypeError(f"disabled pushdown rules must be a list of names, got {disabled!r}")
        names = {rule.name for rule in (rules if rules is not None else default_rules())}
        disabled = frozenset(disabled)
        unknown = sorted(disabled - names)
        if unknown:
            raise ValueError(
                f"unknown pushdown rules {unknown}; available: {', '.join(sorted(names))}"
            )
        return disabled

    def optimize(
        self,
        selections: Iterable[Any],
        context: PushdownContext,
        native: Callable[[PushdownPlan], bool] | None = None,
    ) -> PushdownPlan:
        """Build the pushdown plan for the *selections* of one solve call.

        Parameters
        ----------
        selections : Iterable
            The query's selections.
        context : PushdownContext
            Plan-time facts about the channel data.
        native : Callable, optional
            Whether a plan solves the call without the pandas UDF; such a plan keeps
            all its pushdowns.  ``None``: the UDF always runs.

        Returns
        -------
        PushdownPlan
            The plan; empty when nothing can be pushed down.

        Raises
        ------
        ValueError
            If a per-sample producer finishes or may emit nothing (:func:`~.pipeline.runs`).
        """
        selections = list(selections)
        if not all(isinstance(s, TimeSeriesExpression) for s in selections):
            return PushdownPlan()

        # Classification is memoized across passes; only acceptance changes.
        classify = Classifier(self.rules)
        refused: set[tuple[int, tuple]] = set()
        while True:
            candidates, total = _candidates(selections, classify, context, refused)
            plan = PushdownPlan.build(candidates, total)
            # A solve without the UDF ships nothing to it: it keeps all its pushdowns.
            if plan.is_empty or (not refused and native is not None and native(plan)):
                return plan
            duplicates = _duplicates(candidates)
            if not duplicates:
                return plan
            refused |= duplicates


def _candidates(
    selections: list[TimeSeriesExpression],
    classify: Classifier,
    context: PushdownContext,
    refused: set[tuple[int, tuple]],
) -> tuple[list[tuple[TimeSeriesExpression, Pushdown]], Counter[int]]:
    """The accepted candidates pushed at every use of their selectors, and the selector counts.

    Pushdowns in *refused* (by selector id and variant key) are not accepted, so the walk
    descends to their operands.
    """

    def accept(node: TimeSeriesExpression, pushdown: Pushdown) -> bool:
        key = (pushdown.selector.selector_id, pushdown.variant_key)
        return key not in refused and _accepted(node, pushdown, context)

    total: Counter[int] = Counter()
    candidates: list[tuple[TimeSeriesExpression, Pushdown]] = []
    for selection in selections:
        expected = Counter(s.selector_id for s in selection.get_selectors())
        total.update(expected)
        found, leaves = discover(selection, classify, accept)
        walked = Counter(s.selector_id for s in leaves)
        walked.update(s.selector_id for _, p in found for s in p.consumed)
        # A walk that disagrees with get_selectors() missed or double-counted part
        # of the tree; its candidates can't be trusted to cover all occurrences.
        if walked == expected:
            candidates.extend(found)

    # Candidates read a single selector, so the operands of a dropped candidate
    # read one whose raw rows are shipped anyway and need not be reconsidered.
    while True:
        consumed = Counter(s.selector_id for _, p in candidates for s in p.consumed)
        fully_pushed = {sid for sid, count in consumed.items() if count == total[sid]}
        kept = [
            (node, pushdown)
            for node, pushdown in candidates
            if all(s.selector_id in fully_pushed for s in pushdown.consumed)
        ]
        if len(kept) == len(candidates):
            return kept, total
        candidates = kept


def _duplicates(candidates: list[tuple[TimeSeriesExpression, Pushdown]]) -> set[tuple[int, tuple]]:
    """The roots, by selector id and variant key, whose rows the UDF would get anyway.

    The row rule, from the contracts alone, for a solve with the UDF.  A root that keeps
    the row count ships as many rows as its row source
    (:attr:`~.pushdown.Pushdown.row_source`), so it adds rows wherever it is not alone:

    * a root with the raw row count next to any other variant of its selector would ship
      more rows than the raw channel.  Refused, the walk descends to the raw selector, so
      the selector ships its raw rows and its other pushdowns are dropped too;
    * a root on a source's rows next to another variant with the same row source ships
      those rows twice.  Refused, the walk descends to the source, whose result pandas
      maps.
    """
    by_selector: defaultdict[int, dict[tuple, Pushdown]] = defaultdict(dict)
    for _, pushdown in candidates:
        by_selector[pushdown.selector.selector_id][pushdown.variant_key] = pushdown
    duplicates = set()
    for sid, pushdowns in by_selector.items():
        sources = {key: pushdown.row_source for key, pushdown in pushdowns.items()}
        for key, pushdown in pushdowns.items():
            if not pushdown.contract.keeps_row_count:
                continue
            others = [sources[other] for other in pushdowns if other != key]
            source = sources[key]
            if source is None:
                shipped = bool(others)
            else:
                shipped = any(
                    o is not None and o.variant_key == source.variant_key for o in others
                )
            if shipped:
                duplicates.add((sid, key))
    return duplicates


def _accepted(node: TimeSeriesExpression, pushdown: Pushdown, context: PushdownContext) -> bool:
    """Whether the pipeline can compute *pushdown* for *node* on the channel data.

    The pipeline computes chains on one channel (:attr:`Pushdown.chain`).  The links'
    contracts decide (:func:`~.pipeline.computes`): each link reads what the one below
    it emits, the links below a chunk-by-chunk phase keep the series order, and the
    pipeline runs the links' phases in this order.
    """
    chain = pushdown.chain
    if chain is None:
        # Several sources need their channels synchronized, which no pass does yet.
        return False
    # One channel: every consumed selector and every link's selector is the pushdown's.
    selectors = [*pushdown.consumed, *(link.selector for link in chain)]
    if any(s.selector_id != pushdown.selector.selector_id for s in selectors):
        return False
    if not computes(chain):
        return False
    return all(link.rule.supports(link, context) for link in chain) and _has_result_type(
        node, pushdown
    )


def _has_result_type(node: TimeSeriesExpression, pushdown: Pushdown) -> bool:
    """Whether *node* evaluates to the type results of the pushdown's shape decode into."""
    codec = codec_for(pushdown.contract.emits)
    if codec is None:
        return False
    try:
        actual = node.evaluation_type()
    except Exception:
        # Only disqualifies the candidate; the query's own type inference reports errors.
        return False
    return actual is codec.result_type
