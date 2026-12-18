"""The limit reports of the fleet limits tests."""

import pyspark.sql.functions as F
from e2e_utils import assert_same_rows, check_fingerprint, gold, spark
from fleet_utils import (
    FLEET_CONTAINERS,
    build_limits_report,
    fleet_report,
    limit_conditions,
    oracle_intervals,
    signal_aliases,
    wide_signal_stats,
)

# `build_limits_report` options by variant; `aliased` selects the signals by alias, in their
# target units; `gated` limits only hold while the vehicle moves, `combined` ones while it drives
# faster than 10 m/s.
VARIANTS = {
    "raw": {},
    "debounced": {"debounced": True},
    "aliased": {"aliased": True},
    "mapped": {"aliased": True, "mapped": True},
    "gated": {"gated": True},
    "combined": {"combined": True},
}
# The variants of raw comparisons, checked against plain Spark.
RAW_VARIANTS = {"raw", "aliased", "mapped"}


def run_limits(p, prefixes, pushdown):
    """Run each variant into `<prefixes[variant]>_*` and check it; fails after all variants ran."""
    # Thresholds from all trips, as in the benchmark.
    signals = wide_signal_stats(spark, p.fleet_source)
    failures = []
    for variant, prefix in prefixes.items():
        options = dict(VARIANTS[variant])
        aliased = options.pop("aliased", False)
        aliases = signal_aliases(spark, p.fleet_source) if aliased else None
        report = fleet_report(p, prefix, pushdown=pushdown, aliased=aliased)
        build_limits_report(report, signals, aliases=aliases, **options)
        report.run()
        checks = [lambda: check_fingerprint(p, prefix, f"fleet_limits_{variant}")]
        if variant in RAW_VARIANTS:
            mapped = options.get("mapped", False)
            checks.insert(0, lambda: check_raw_limits(p, prefix, signals, aliases, mapped))
        for check in checks:
            try:
                check()
            except AssertionError as e:
                print(e)
                failures.append((str(e) or repr(e)).splitlines()[0])
    assert not failures, "\n".join(failures)


def check_raw_limits(p, prefix, signals, aliases=None, mapped=False):
    """The raw limit events equal `oracle_intervals`."""
    names = gold(p, "event_dimension", prefix=prefix).select("event_id", "event_name")
    actual = (
        gold(p, "event_instance_fact", prefix=prefix)
        .join(names, "event_id")
        .select(
            F.col("container_id").cast("long"),
            "event_name",
            F.col("start_ts").cast("double"),
            F.col("end_ts").cast("double"),
        )
    )
    expected = oracle_intervals(
        spark, p.fleet_source, FLEET_CONTAINERS, limit_conditions(signals, aliases, mapped)
    ).select(F.col("container_id").cast("long"), "event_name", "start_ts", "end_ts")
    assert expected.count() > 0, "no limit violations in the fleet trips"
    assert_same_rows(f"{prefix} limit events", actual, expected)
