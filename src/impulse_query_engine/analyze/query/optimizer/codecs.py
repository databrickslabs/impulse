"""How a pushdown's result leaves Spark, defined once per shape of its rows."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import numpy as np
import pyspark.sql.functions as F
from pyspark.sql import Column

from impulse_query_engine.model.series.intervals import Intervals
from impulse_query_engine.model.series.sample_series import SampleSeries

from .context import nan_to_null
from .contract import Shape

if TYPE_CHECKING:
    from impulse_query_engine.analyze.query.solvers.default_solver import TimeSeriesCache

    from .plan import PushedNode


@dataclass(frozen=True)
class ShapeCodec:
    """The result of a pushdown whose rows have one shape.

    Parameters
    ----------
    result_type : type
        Core-model class the pushed node evaluates to.
    decode : Callable
        Builds the node's result in the UDF from its variant's derived rows.
    native_value : Callable, optional
        The node's ``solve()`` value for one container, built in Spark from the series'
        shipped rows (an array of :data:`~.context.ELEMENT_TYPE` structs in series
        order), NaN as the UDF's Arrow output encodes it.  ``None``: only the UDF
        produces it.
    channel_rows : bool
        Whether the derived rows are the rows of a calculated channel as they are.
    """

    result_type: type
    decode: Callable[[PushedNode, TimeSeriesCache], Any]
    native_value: Callable[[Column], Column] | None = None
    channel_rows: bool = False


def _samples(pushed: PushedNode, cache: TimeSeriesCache) -> SampleSeries:
    # The derived rows are the samples; the cache loads them like raw rows, converting
    # values Spark did not convert.
    (selector,) = pushed.selectors
    return selector.build(cache, variant=pushed.variant, converted=pushed.converted)


def _intervals(pushed: PushedNode, cache: TimeSeriesCache) -> Intervals:
    # The derived rows are the intervals.
    rows = _samples(pushed, cache)
    order = np.lexsort((rows.tends, rows.tstarts))
    return Intervals(rows.tstarts[order], rows.tends[order])


def _interval_pairs(rows: Column) -> Column:
    # Intervals.get_data(), with NaN as the UDF's Arrow output encodes it: null.
    return F.transform(rows, lambda r: F.array(nan_to_null(r["tstart"]), nan_to_null(r["tend"])))


_CODECS: Mapping[Shape, ShapeCodec] = MappingProxyType(
    {
        Shape.SAMPLES: ShapeCodec(SampleSeries, _samples, channel_rows=True),
        Shape.INTERVALS: ShapeCodec(Intervals, _intervals, native_value=_interval_pairs),
    }
)


def codec_for(shape: Shape) -> ShapeCodec | None:
    """The codec of *shape*, or ``None`` while no rule's result has that shape."""
    return _CODECS.get(shape)
