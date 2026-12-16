# pylint: disable=missing-function-docstring
"""The benchmark's pandas references: which run, and what pushdown scenarios compare with."""

import os
import sys
from types import SimpleNamespace

import pytest

# The notebooks import the benchmark modules from their folder.
sys.path.insert(0, os.path.dirname(__file__))
import benchmark_report as br  # noqa: E402

REFERENCES = {"limits_debounced", "limits_resampled_10hz", "limits_aliased_mapped"}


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
    native = {
        "limits_pushdown",
        "limits_resampled_10hz_pushdown",
        "limits_aliased_mapped_pushdown",
    }
    for scenario, invariants in br.PLAN_INVARIANTS["serverless"].items():
        assert (in_photon in invariants) is (scenario in native)
    # The job cluster has no Photon: no such invariant.
    assert not any(in_photon in i for i in br.PLAN_INVARIANTS["cluster"].values())


def test_pair_invariants_warn_for_now():
    assert br.PAIR_INVARIANTS == [("solve.sum.container_shuffle_rows", "<=")]
    assert br.PAIR_INVARIANTS_GATED == {"cluster": False, "serverless": False}
    pushdown = {"plan_incomplete": 0.0, "solve.sum.container_shuffle_rows": 1.0}
    pair = {"plan_incomplete": 0.0, "solve.sum.container_shuffle_rows": 2.0}
    assert br.broken_pair_invariants(pushdown, pair) == []
    assert br.broken_pair_invariants(pair, pushdown)
