"""The built-in pushdown rules."""

from .condition import ConditionPushdownRule
from .intervals import DebouncePushdownRule, FilterPushdownRule, MergeIntervalsPushdownRule
from .map import MapPushdownRule
from .resample import ResamplePushdownRule
from .sync import (
    IntervalAndPushdownRule,
    IntervalOrPushdownRule,
    SeriesArithmeticPushdownRule,
    SeriesComparisonPushdownRule,
    WherePushdownRule,
)

__all__ = [
    "ConditionPushdownRule",
    "DebouncePushdownRule",
    "FilterPushdownRule",
    "IntervalAndPushdownRule",
    "IntervalOrPushdownRule",
    "MapPushdownRule",
    "MergeIntervalsPushdownRule",
    "ResamplePushdownRule",
    "SeriesArithmeticPushdownRule",
    "SeriesComparisonPushdownRule",
    "WherePushdownRule",
]
