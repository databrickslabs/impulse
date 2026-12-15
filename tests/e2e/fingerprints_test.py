# pylint: disable=missing-function-docstring
"""Fingerprint comparison and the order-independent `rows_hash` (`fingerprints`)."""

import os
import sys

from tests.conftest import spark

# The notebooks import the e2e modules from their folder.
sys.path.insert(0, os.path.dirname(__file__))
from fingerprints import describe_diff, fingerprint, fingerprint_diff  # noqa: E402

EXPECTED = {"events.count": 10.0, "events.start_ts": 1.5e16, "events.rows_hash": 123.0}


def test_equal_fingerprints_have_no_diff():
    assert fingerprint_diff(dict(EXPECTED), EXPECTED, 1e-9, exact_hashes=True) == []


def test_sums_within_the_tolerance_are_equal():
    actual = {**EXPECTED, "events.start_ts": 1.5e16 * (1 + 1e-12)}
    assert fingerprint_diff(actual, EXPECTED, 1e-9, exact_hashes=True) == []
    assert fingerprint_diff(actual, EXPECTED, 1e-15, exact_hashes=True) == ["events.start_ts"]


def test_small_values_have_an_absolute_tolerance():
    assert fingerprint_diff({"t.count": 0.0}, {"t.count": 1e-12}, 1e-9) == []
    assert fingerprint_diff({"t.count": 0.0}, {"t.count": 1.0}, 1e-9) == ["t.count"]


def test_hashes_compare_exactly_only_with_exact_hashes():
    actual = {**EXPECTED, "events.rows_hash": 124.0}
    assert fingerprint_diff(actual, EXPECTED, 1e-9) == []
    assert fingerprint_diff(actual, EXPECTED, 1e-9, exact_hashes=True) == ["events.rows_hash"]


def test_missing_and_extra_keys_differ():
    actual = {k: v for k, v in EXPECTED.items() if k != "events.count"}
    actual["other.count"] = 1.0
    diff = fingerprint_diff(actual, EXPECTED, 1e-9, exact_hashes=True)
    assert diff == ["events.count", "other.count"]
    assert describe_diff(actual, EXPECTED, diff) == [
        "events.count: missing (expected 10.0)",
        "other.count: 1.0 (expected missing)",
    ]


def test_a_missing_expected_file_differs_everywhere():
    assert fingerprint_diff(EXPECTED, None, 1e-9, exact_hashes=True) == sorted(EXPECTED)


def test_fingerprint_of_a_prefix_is_order_independent(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS spark_catalog.fingerprints_test")
    try:
        rows = [(1, 10, 1.5, 7), (2, 20, float("nan"), 8), (3, 30, 2.5, 9)]
        schema = "container_id long, start_ts long, value double, event_id int"
        df = spark.createDataFrame(rows, schema)
        df.write.saveAsTable("spark_catalog.fingerprints_test.a_events")
        df.orderBy(df.container_id.desc()).write.saveAsTable(
            "spark_catalog.fingerprints_test.b_events"
        )
        # Another prefix whose name starts like `a`: not part of `a`'s fingerprint.
        df.limit(1).write.saveAsTable("spark_catalog.fingerprints_test.ab_events")

        a = fingerprint(spark, "spark_catalog", "fingerprints_test", "a")
        b = fingerprint(spark, "spark_catalog", "fingerprints_test", "b")

        assert a == b
        # Ids and NaNs are left out of the sums, not of the hash.
        assert set(a) == {"events.count", "events.start_ts", "events.value", "events.rows_hash"}
        assert (a["events.count"], a["events.start_ts"], a["events.value"]) == (3.0, 60.0, 4.0)
        changed = spark.createDataFrame(
            [(1, 10, 1.5, 7), (2, 20, 2.0, 8), (3, 30, 2.5, 9)], schema
        )
        changed.write.saveAsTable("spark_catalog.fingerprints_test.c_events")
        c = fingerprint(spark, "spark_catalog", "fingerprints_test", "c")
        assert c["events.rows_hash"] != a["events.rows_hash"]
    finally:
        spark.sql("DROP SCHEMA IF EXISTS spark_catalog.fingerprints_test CASCADE")
