# pylint: disable=missing-function-docstring
"""The benchmark's pandas references, plan invariants and scenario versions."""

import os
import sys
from types import SimpleNamespace

import pytest
from pyspark.sql import SparkSession

from tests.conftest import spark

# The notebooks import the benchmark modules from their folder.
sys.path.insert(0, os.path.dirname(__file__))
import benchmark_report as br  # noqa: E402

REFERENCES = {
    "limits_debounced",
    "limits_resampled_10hz",
    "limits_aliased_mapped",
    "limits_gated",
    "limits_combined",
    "power_limits",
}


def test_references_are_pushdown_pairs_and_not_gated():
    assert br.REFERENCE_SCENARIOS == REFERENCES
    assert REFERENCES <= set(br.PUSHDOWN_PAIRS.values())
    assert not REFERENCES & br.GATED_SCENARIOS
    # The other pandas references and every pushdown scenario stay gated.
    assert {"full", "limits", *br.PUSHDOWN_PAIRS} <= br.GATED_SCENARIOS
    # Each scenario runs in one task.
    assert sorted(br.SCENARIOS) == sorted(set(br.SCENARIOS))
    assert set(br.TASKS["run_references"][1]) == REFERENCES


@pytest.mark.parametrize(
    "mode, requested, stored, overridden, expected",
    [
        # Without stored references, e.g. after a version bump: all run.
        ("auto", set(), set(), False, REFERENCES),
        # With all stored: none.
        ("auto", set(), REFERENCES, False, set()),
        # Only those without a stored one.
        ("auto", set(), REFERENCES - {"limits_aliased_mapped"}, False, {"limits_aliased_mapped"}),
        # Named by the `scenarios` parameter.
        ("auto", {"limits_debounced", "full"}, REFERENCES, False, {"limits_debounced"}),
        # Config overrides: stored references don't apply.
        ("auto", set(), REFERENCES, True, REFERENCES),
        ("always", set(), REFERENCES, False, REFERENCES),
    ],
)
def test_references_to_run(mode, requested, stored, overridden, expected):
    assert br.references_to_run(mode, requested, stored, overridden) == expected


def test_pair_reference():
    this_run = SimpleNamespace(job_run_id="2")
    stored_row = SimpleNamespace(job_run_id="1")
    # This run's row first, even with a stored one.
    assert br.pair_reference("limits", {"limits": this_run}, {"limits": stored_row}) == (
        this_run,
        False,
    )
    assert br.pair_reference("limits", {}, {"limits": stored_row}) == (stored_row, True)
    assert br.pair_reference("limits", {}, {}) == (None, False)


def test_photon_invariant_on_serverless_for_scenarios_without_the_udf():
    in_photon = br.PlanInvariant("solve.max.photon_fallbacks", "==", 0)
    no_udf = br.PlanInvariant("solve.max.python_udf_ops", "==", 0)
    for invariants in br.PLAN_INVARIANTS["serverless"].values():
        assert (in_photon in invariants) is (no_udf in invariants)
    # The job cluster has no Photon: no such invariant.
    assert not any(in_photon in i for i in br.PLAN_INVARIANTS["cluster"].values())


def test_pair_invariants():
    pushdown = {"plan_incomplete": 0.0, "solve.sum.container_shuffle_rows": 1.0}
    pair = {"plan_incomplete": 0.0, "solve.sum.container_shuffle_rows": 2.0}
    assert br.broken_pair_invariants(pushdown, pair) == []
    assert br.broken_pair_invariants(pair, pushdown)


def test_every_pushdown_scenario_has_a_scan_budget():
    budget = {"solve.max.extra_full_scans", "solve.max.extra_narrow_scans"}
    for compute, scenarios in br.PLAN_INVARIANTS.items():
        assert set(scenarios) == set(br.PUSHDOWN_PAIRS), compute
        for invariants in scenarios.values():
            assert budget <= {i.key for i in invariants}


def test_scenario_versions():
    assert set(br.SCENARIO_VERSIONS) <= set(br.SCENARIOS)
    assert all(isinstance(v, int) and v >= 1 for v in br.SCENARIO_VERSIONS.values())
    # Scenarios without an entry are at version 0, as rows from before the column.
    unlisted = set(br.SCENARIOS) - set(br.SCENARIO_VERSIONS)
    assert all(br.scenario_version(s) == 0 for s in unlisted)
    assert all(br.scenario_version(s) == v for s, v in br.SCENARIO_VERSIONS.items())


def test_baselines_take_rows_of_the_current_scenario_version(spark: SparkSession, monkeypatch):
    rows = spark.createDataFrame(
        [
            ("full", None),
            ("full", 0),
            ("full_pushdown", None),
            ("full_pushdown", 1),
            ("limits", 1),
        ],
        "scenario string, scenario_version int",
    )

    def kept():
        selected = rows.where(br.of_current_scenario_version())
        return [tuple(r) for r in selected.orderBy("scenario", "scenario_version").collect()]

    # Rows from before the column are of version 0.
    monkeypatch.setattr(br, "SCENARIO_VERSIONS", {})
    assert kept() == [("full", None), ("full", 0), ("full_pushdown", None)]
    monkeypatch.setattr(br, "SCENARIO_VERSIONS", {"full_pushdown": 1, "limits": 2})
    # A bump restarts only that scenario's baseline.
    assert kept() == [("full", None), ("full", 0), ("full_pushdown", 1)]
