# pylint: disable=missing-function-docstring
"""Unit tests for the CalculatedChannel aggregation class.

Covers construction (identity storage, the `_alias` rule, the deterministic
`channel_id`), the `canonical_identity` encoding, delegation of the expression
interface to the wrapped expression, and validation.
"""

import zlib

import pyspark.sql.types as T
import pytest

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesExpression,
)
from impulse_query_engine.analyze.query.aggregations.aggregation import Aggregation
from impulse_query_engine.analyze.query.channels.calculated_channel import (
    CalculatedChannel,
)
from impulse_query_engine.model.series.sample_series import SampleSeries


class _StubExpr(TimeSeriesExpression):
    """Minimal TimeSeriesExpression recording delegation and returning a series."""

    def __init__(self, series=None):
        super().__init__()
        self._series = series if series is not None else SampleSeries([0], [100], [1.0])
        self._selectors = ["sel"]

    def build(self, cache):
        return self._series

    def get_selectors(self):
        return self._selectors

    def get_selector_expr(self):
        return "selector_expr"

    def get_required_tag_exprs(self):
        return {"tag_expr"}

    def required_tags(self):
        return {"tag"}

    def __str__(self):
        return "<StubExpr>"


class TestConstruction:
    def test_is_time_series_expression_not_aggregation(self):
        # It builds to a SampleSeries (a labeled derived signal), so it is a
        # plain TimeSeriesExpression, not an Aggregation (a reduction).
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "speed_kmh"})
        assert isinstance(cc, TimeSeriesExpression)
        assert not isinstance(cc, Aggregation)

    def test_identity_stored(self):
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "speed_kmh", "data_key": "CALC"})
        assert cc.identity == {"channel_name": "speed_kmh", "data_key": "CALC"}

    def test_alias_concatenates_identity_values(self):
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "Eng_RPM", "data_key": "TM"})
        assert cc._alias == "Eng_RPM::TM"

    def test_alias_single_identity(self):
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "speed_kmh"})
        assert cc._alias == "speed_kmh"

    def test_explicit_alias_overrides(self):
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "speed_kmh"})
        cc.alias("renamed")
        assert cc._alias == "renamed"

    def test_channel_id_deterministic_from_identity(self):
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "x"})
        expected = zlib.crc32(cc.canonical_identity().encode()) & 0x7FFFFFFF
        assert cc.channel_id == expected

    def test_channel_id_positive_int32(self):
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "x"})
        assert 0 <= cc.channel_id <= 0x7FFFFFFF

    def test_channel_id_identity_derived_not_name(self):
        # Same identity (any key order) → same id; different identity → different id.
        a = CalculatedChannel(_StubExpr(), {"channel_name": "s", "data_key": "CALC"})
        b = CalculatedChannel(_StubExpr(), {"data_key": "CALC", "channel_name": "s"})
        c = CalculatedChannel(_StubExpr(), {"channel_name": "other", "data_key": "CALC"})
        assert a.channel_id == b.channel_id
        assert a.channel_id != c.channel_id

    def test_empty_identity_raises(self):
        with pytest.raises(ValueError, match="non-empty identity"):
            CalculatedChannel(_StubExpr(), {})


class TestChannelIdType:
    """The id follows the silver channel_id type: an int, or the same number as a str."""

    _IDENTITY = {"channel_name": "power"}

    def _crc(self, cc):
        return zlib.crc32(cc.canonical_identity().encode()) & 0x7FFFFFFF

    def test_default_is_int_crc(self):
        cc = CalculatedChannel(_StubExpr(), self._IDENTITY)
        assert cc.channel_id_type == T.LongType()
        assert cc.channel_id == self._crc(cc)

    @pytest.mark.parametrize("dtype", [T.IntegerType(), T.LongType()])
    def test_integer_sources_keep_int_crc(self, dtype):
        cc = CalculatedChannel(_StubExpr(), self._IDENTITY)
        cc.set_channel_id_type(dtype)
        assert cc.channel_id_type == dtype
        assert cc.channel_id == self._crc(cc)
        assert isinstance(cc.channel_id, int)

    def test_string_source_gives_same_number_as_str(self):
        cc = CalculatedChannel(_StubExpr(), self._IDENTITY)
        cc.set_channel_id_type(T.StringType())
        assert cc.channel_id == str(self._crc(cc))
        # The identity encoding, and with it the definition, is unaffected.
        assert cc.canonical_identity() == "channel_name=power"

    def test_type_survives_alias(self):
        cc = CalculatedChannel(_StubExpr(), self._IDENTITY)
        cc.set_channel_id_type(T.StringType())
        assert cc.alias("renamed").channel_id == str(self._crc(cc))

    @pytest.mark.parametrize("dtype", [T.ShortType(), T.DoubleType(), T.DecimalType(10, 0)])
    def test_unsupported_type_is_not_implemented_yet(self, dtype):
        cc = CalculatedChannel(_StubExpr(), self._IDENTITY)
        with pytest.raises(ValueError, match="not implemented yet"):
            cc.set_channel_id_type(dtype)
        # A rejected type leaves the channel unchanged.
        assert cc.channel_id_type == T.LongType()


class TestCanonicalIdentity:
    def test_sorted_and_stable(self):
        cc1 = CalculatedChannel(_StubExpr(), {"channel_name": "s", "data_key": "CALC"})
        cc2 = CalculatedChannel(_StubExpr(), {"data_key": "CALC", "channel_name": "s"})
        assert cc1.canonical_identity() == "channel_name=s::data_key=CALC"
        # Order-independent: same identity, different key order → same encoding.
        assert cc1.canonical_identity() == cc2.canonical_identity()

    def test_distinct_identities_differ(self):
        a = CalculatedChannel(_StubExpr(), {"channel_name": "a"}).canonical_identity()
        b = CalculatedChannel(_StubExpr(), {"channel_name": "b"}).canonical_identity()
        assert a != b


class TestDelegation:
    def test_build_returns_raw_arrays(self):
        series = SampleSeries([0, 100], [100, 200], [3.0, 4.0])
        cc = CalculatedChannel(_StubExpr(series), {"channel_name": "x"})
        tstarts, tends, values = cc.build(cache=None)
        assert list(tstarts) == [0, 100]
        assert list(tends) == [100, 200]
        assert list(values) == [3.0, 4.0]

    def test_get_selectors_delegates(self):
        expr = _StubExpr()
        cc = CalculatedChannel(expr, {"channel_name": "x"})
        assert cc.get_selectors() == expr._selectors

    def test_selector_interface_delegates(self):
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "x"})
        assert cc.get_selector_expr() == "selector_expr"
        assert cc.get_required_tag_exprs() == {"tag_expr"}
        assert cc.required_tags() == {"tag"}

    def test_dtype_is_struct_of_arrays(self):
        # build() returns the raw (tstarts, tends, values) arrays → a struct of
        # three arrays (long, long, double) mirroring the narrow output.
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "x"})
        assert cc.dtype() == T.StructType(
            [
                T.StructField("tstarts", T.ArrayType(T.LongType())),
                T.StructField("tends", T.ArrayType(T.LongType())),
                T.StructField("values", T.ArrayType(T.DoubleType())),
            ]
        )

    def test_evaluation_type_is_tuple(self):
        # build() now yields a (tstarts, tends, values) tuple, not a SampleSeries.
        cc = CalculatedChannel(_StubExpr(), {"channel_name": "x"})
        assert cc.evaluation_type() is tuple
