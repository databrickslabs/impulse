# pylint: disable=missing-function-docstring
"""Integration tests: calculated channels on a silver source with string channel ids.

Runs the same reports through ``Report.run()`` on the integer-keyed
``spark_catalog.silver`` tables and on ``spark_catalog.silver_string_ids``, the same
data with ``channel_id`` cast to string (see ``setup_string_channel_id_db``). A full
report (event, histograms, statistics and a calculated channel) must give the same gold
rows on both. The string-keyed calculated-channel tables must carry the id as a string
and be recognised as unchanged by an incremental re-run. An incremental run must refuse
to mix them with integer-keyed calculated-channel tables, while a full run rewrites those.
"""

from unittest.mock import create_autospec

import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest
from databricks.sdk import WorkspaceClient
from pyspark.testing import assertDataFrameEqual

from impulse_reporting.channels.calculated_channel import CalculatedChannel
from impulse_reporting.config.config_parser import (
    CalculatedChannels,
    ImpulseConfig,
    IncrementalConfig,
    Source,
    UnitySink,
)
from impulse_reporting.core.report import Report
from impulse_reporting.events.basic_event import BasicEvent
from tests.conftest import setup_string_channel_id_db, spark  # noqa: F401  (pytest fixtures)
from tests.impulse_reporting.integration.test_helpers import add_histograms_aggregations

_STRING_SILVER = "silver_string_ids"
_INT_SILVER = "silver"
# Gold tables of events and aggregations: they carry no channel_id.
_EVENT_AND_AGGREGATION_FACTS = (
    "event_instance_fact",
    "histogram_fact",
    "histogram2d_fact",
    "stats_aggregator_fact",
)
_CALCULATED_CHANNEL_TABLES = (
    "calculated_channel_fact",
    "calculated_channel_dimension",
    "calculated_channel_metrics",
)


def _gold_tables(prefix):
    base = f"spark_catalog.gold.{prefix}_calculated_channel"
    return f"{base}_fact", f"{base}_dimension", f"{base}_metrics"


def _report(spark, silver_schema, prefix, incremental=False):
    config = ImpulseConfig(
        source=Source(
            container_metrics_table=f"spark_catalog.{silver_schema}.container_metrics",
            channel_metrics_table=f"spark_catalog.{silver_schema}.channel_metrics",
            channels_uri=f"spark_catalog.{silver_schema}.channels",
        ),
        unity_sink=UnitySink(catalog="spark_catalog", schema="gold", table_prefix=prefix),
        incremental=IncrementalConfig(
            enabled=incremental,
            silver_last_modified_column="timestamp",
            gold_last_modified_column="_created_at",
        ),
        calculated_channels=CalculatedChannels(emit_channel_metrics=True),
    )
    return Report(
        name="calc_channel_report",
        spark=spark,
        workspace_client=create_autospec(WorkspaceClient),
        config=dict(config),
    )


def _add_speed_kmh(report):
    q = report.get_db().query
    ch = CalculatedChannel(
        name="speed_kmh",
        expr=q.channel(channel_name="Vehicle Speed Sensor") * 3.6,
        identity={"channel_name": "speed_kmh", "data_key": "CALC"},
    )
    report.add_calculated_channel(ch)
    return ch


def _rows(df, columns):
    return {tuple(r[c] for c in columns) for r in df.select(*columns).collect()}


def _gold(spark, prefix, table):
    """A gold table without its ``_``-prefixed bookkeeping columns (e.g. ``_created_at``)."""
    df = spark.read.table(f"spark_catalog.gold.{prefix}_{table}")
    return df.select([c for c in df.columns if not c.startswith("_")])


def _run_full_report(spark, silver_schema, prefix):
    """Run an event, histograms, statistics and a calculated channel over the same signals."""
    report = _report(spark, silver_schema, prefix)
    q = report.get_db().query
    rpm = q.channel(channel_name="Engine RPM")
    speed = q.channel(channel_name="Vehicle Speed Sensor")
    driving = BasicEvent(name="driving", expr=speed > 1)
    report.add_event(driving)
    add_histograms_aggregations(
        report,
        rpm,
        speed,
        speed,
        event=driving,
        stats_aggregator_config={
            "name": "driving_stats",
            "input_expressions": [rpm, speed, speed * 3.6],
            "statistics": ["min", "mean", "max"],
            "channel_names": ["Engine RPM", "Vehicle Speed Sensor", "speed_kmh"],
        },
    )
    _add_speed_kmh(report)
    report.run()


def test_full_report_on_string_ids_matches_integer_ids(spark, setup_string_channel_id_db):
    _run_full_report(spark, _INT_SILVER, "int_report")
    _run_full_report(spark, _STRING_SILVER, "string_report")

    # Events and aggregations carry no channel_id, so string ids change none of their rows.
    for table in _EVENT_AND_AGGREGATION_FACTS:
        string_ids = _gold(spark, "string_report", table)
        assert string_ids.count() > 0, table
        assertDataFrameEqual(string_ids, _gold(spark, "int_report", table))

    # The calculated-channel tables differ only in the id's type: the string ids are the
    # integer ids as text.
    for table in _CALCULATED_CHANNEL_TABLES:
        string_ids = _gold(spark, "string_report", table)
        int_ids = _gold(spark, "int_report", table)
        assert string_ids.count() > 0, table
        assert string_ids.schema["channel_id"].dataType == T.StringType(), table
        assertDataFrameEqual(
            string_ids, int_ids.withColumn("channel_id", F.col("channel_id").cast("string"))
        )
    int_dimension = _gold(spark, "int_report", "calculated_channel_dimension")
    assert int_dimension.schema["channel_id"].dataType == T.LongType()


def test_string_ids_give_the_integer_results_with_string_ids(spark, setup_string_channel_id_db):
    int_report = _report(spark, _INT_SILVER, prefix="int_ids")
    int_ch = _add_speed_kmh(int_report)
    int_report.run()

    str_report = _report(spark, _STRING_SILVER, prefix="string_ids")
    str_ch = _add_speed_kmh(str_report)
    str_report.run()

    # Same identity, same id: an int for the integer source, its digits for the string one.
    assert isinstance(int_ch.get_id(), int)
    assert str_ch.get_id() == str(int_ch.get_id())

    str_fact, str_dim, str_metrics = _gold_tables("string_ids")
    for table in (str_fact, str_dim, str_metrics):
        df = spark.read.table(table)
        assert df.schema["channel_id"].dataType == T.StringType(), table
        assert _rows(df, ["channel_id"]) == {(str_ch.get_id(),)}, table

    int_fact, int_dim, int_metrics = _gold_tables("int_ids")
    # The integer-keyed report is unchanged: the dimension keeps its long channel_id.
    assert spark.read.table(int_dim).schema["channel_id"].dataType == T.LongType()

    samples = ["container_id", "tstart", "tend", "value"]
    assert _rows(spark.read.table(str_fact), samples) == _rows(spark.read.table(int_fact), samples)
    kpis = ["container_id", "duration", "min", "max", "mean"]
    assert _rows(spark.read.table(str_metrics), kpis) == _rows(spark.read.table(int_metrics), kpis)
    # The dimension joins the identity to the string id.
    identity = spark.read.table(str_dim).select(F.col("identity").getItem("channel_name"))
    assert [r[0] for r in identity.collect()] == ["speed_kmh"]


def test_string_ids_are_unchanged_on_incremental_rerun(spark, setup_string_channel_id_db):
    r1 = _report(spark, _STRING_SILVER, prefix="string_ids")
    _add_speed_kmh(r1)
    r1.run()
    fact, _, _ = _gold_tables("string_ids")
    before = _rows(spark.read.table(fact), ["channel_id", "tstart", "_created_at"])

    r2 = _report(spark, _STRING_SILVER, prefix="string_ids", incremental=True)
    _add_speed_kmh(r2)
    r2.run()

    # The stored string id matched the channel's id, so its definition counted as
    # unchanged and no fact row was rewritten (a changed channel would be recomputed
    # over all containers, giving every row a new _created_at).
    after = _rows(spark.read.table(fact), ["channel_id", "tstart", "_created_at"])
    assert after == before


_MIXED_ID_TYPES = "stores channel_id as \\w+, but the silver channel_id of this report is string"


def test_incremental_string_ids_into_integer_id_tables_raise_before_the_solve(
    spark, setup_string_channel_id_db, monkeypatch
):
    int_report = _report(spark, _INT_SILVER, prefix="shared")
    _add_speed_kmh(int_report)
    int_report.run()

    def _solve(*args, **kwargs):
        raise AssertionError("the report was solved before the channel_id check")

    monkeypatch.setattr(Report, "_solve_expressions_batched", _solve)
    str_report = _report(spark, _STRING_SILVER, prefix="shared", incremental=True)
    _add_speed_kmh(str_report)
    with pytest.raises(ValueError, match=_MIXED_ID_TYPES):
        str_report.run()


def test_full_run_rewrites_integer_id_tables_with_string_ids(spark, setup_string_channel_id_db):
    int_report = _report(spark, _INT_SILVER, prefix="shared")
    _add_speed_kmh(int_report)
    int_report.run()

    # A full run overwrites the calculated-channel tables together with their schema.
    str_report = _report(spark, _STRING_SILVER, prefix="shared")
    str_ch = _add_speed_kmh(str_report)
    str_report.run()

    for table in _gold_tables("shared"):
        df = spark.read.table(table)
        assert df.schema["channel_id"].dataType == T.StringType(), table
        assert _rows(df, ["channel_id"]) == {(str_ch.get_id(),)}, table


def test_string_ids_into_integer_fact_without_dimension_raise(spark, setup_string_channel_id_db):
    int_report = _report(spark, _INT_SILVER, prefix="shared")
    _add_speed_kmh(int_report)
    int_report.run()
    fact, dimension, _ = _gold_tables("shared")
    spark.sql(f"DROP TABLE {dimension}")

    # Without the dimension, the integer fact table must still reject string ids.
    str_report = _report(spark, _STRING_SILVER, prefix="shared", incremental=True)
    _add_speed_kmh(str_report)
    with pytest.raises(ValueError, match=f"{fact} {_MIXED_ID_TYPES}"):
        str_report.run()
