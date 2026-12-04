"""Rule-based optimizer choosing the subtrees Spark computes ahead of the pandas UDF."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from functools import cache, partial
from types import MappingProxyType
from typing import Any

from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesExpression

from .condition_rule import ConditionPushdownRule
from .plan import PushdownPlan
from .pushdown import Pushdown, PushdownContext, PushdownRule, check_name
from .resample_rule import ResamplePushdownRule
from .traversal import Classifier, discover


def default_rules() -> tuple[PushdownRule, ...]:
    """All built-in pushdown rules."""
    return (ResamplePushdownRule(), ConditionPushdownRule())


@cache
def builtin_rules() -> Mapping[str, PushdownRule]:
    """The built-in rules by name; the UDF resolves :attr:`PushedNode.rule` here."""
    return MappingProxyType({rule.name: rule for rule in default_rules()})


class QueryOptimizer:
    """Plans which subtrees of a solve's selections are computed natively in Spark.

    Nodes are classified bottom-up (:class:`~.traversal.Classifier`), and the
    topmost classified nodes whose pushdown the channel data supports are the
    candidates; a node that is not supported leaves its operands as candidates.

    All selections of a solve share the raw data of their physical channels, so
    a subtree is pushed down only when **every** occurrence of its input selector,
    across all selections, sits inside a pushed-down subtree.  Then the raw rows
    of that selector are no longer needed and are replaced by the (smaller)
    derived rows.  Selectors used anywhere else keep their raw data, and their
    subtrees are evaluated in pandas as before.

    Parameters
    ----------
    rules : Sequence[PushdownRule], optional
        Rules to apply, in priority order.  Defaults to :func:`default_rules`.
    """

    def __init__(self, rules: Sequence[PushdownRule] | None = None):
        self.rules: tuple[PushdownRule, ...] = (
            tuple(rules) if rules is not None else default_rules()
        )
        names = [check_name("rule", rule.name) for rule in self.rules]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(f"pushdown rule names must be unique: {duplicates}")
        for rule in self.rules:
            # Presence rows and the finishing pass come from the ordered pass only.
            if not rule.ordered and (rule.may_emit_nothing or rule.finishes):
                raise ValueError(
                    f"pushdown rule {rule.name!r}: may_emit_nothing and finishes need an "
                    "ordered rule"
                )
            # Rows merged chunk by chunk must be completed by the finishing pass.
            if rule.chunk_local and not rule.finishes:
                raise ValueError(f"pushdown rule {rule.name!r}: chunk_local needs finishes")

    def optimize(self, selections: Iterable[Any], context: PushdownContext) -> PushdownPlan:
        """Build the pushdown plan for the *selections* of one solve call.

        Parameters
        ----------
        selections : Iterable
            The query's selections.
        context : PushdownContext
            Plan-time facts about the channel data.

        Returns
        -------
        PushdownPlan
            The plan; empty when nothing can be pushed down.
        """
        selections = list(selections)
        if not all(isinstance(s, TimeSeriesExpression) for s in selections):
            return PushdownPlan()

        classify = Classifier(self.rules)
        accept = partial(_accepted, context=context)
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
                break
            candidates = kept

        return PushdownPlan.build(candidates, total)


def _accepted(node: TimeSeriesExpression, pushdown: Pushdown, context: PushdownContext) -> bool:
    """Whether the pipeline can compute *pushdown* for *node* on the channel data.

    The pipeline computes chains on one channel (:attr:`Pushdown.chain`): the
    producer's pass, with the row-local steps of the links above it applied to its
    rows; only the last link may finish them.  A chunk-local last link joins rows
    chunk by chunk, so the links below it must keep the series order.
    """
    chain = pushdown.chain
    if chain is None:
        # Several sources need their channels synchronized, which no pass does yet.
        return False
    # One channel: every consumed selector and every link's selector is the pushdown's.
    selectors = [*pushdown.consumed, *(link.selector for link in chain)]
    if any(s.selector_id != pushdown.selector.selector_id for s in selectors):
        return False
    if not all(link.rule.has_step(link) for link in chain[1:]):
        return False
    if any(link.rule.finishes for link in chain[:-1]):
        return False
    staged = len(chain) > 1 and chain[-1].rule.chunk_local
    if staged and not all(link.rule.emits_in_order(link) for link in chain[:-1]):
        return False
    return all(link.rule.supports(link, context) for link in chain) and _has_result_type(
        node, pushdown
    )


def _has_result_type(node: TimeSeriesExpression, pushdown: Pushdown) -> bool:
    """Whether *node* evaluates to the type the rule decodes into."""
    try:
        actual = node.evaluation_type()
    except Exception:
        # Only disqualifies the candidate; the query's own type inference reports errors.
        return False
    return actual is pushdown.rule.result_type(pushdown)
