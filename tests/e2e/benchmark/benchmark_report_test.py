# pylint: disable=missing-function-docstring
"""The benchmark's pandas references: which run, and what pushdown scenarios compare with."""

import os
import sys
from types import SimpleNamespace

import pytest

# The notebooks import the benchmark modules from their folder.
sys.path.insert(0, os.path.dirname(__file__))
import benchmark_report as br  # noqa: E402

REFERENCES = {
    "limits_debounced",
    "limits_resampled",
    "limits_aliased",
    "limits_resampled_10hz",
    "limits_mapped",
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
        ("auto", set(), REFERENCES - {"limits_aliased"}, False, {"limits_aliased"}),
        # Named by the `scenarios` parameter.
        ("auto", {"limits_resampled", "full"}, REFERENCES, False, {"limits_resampled"}),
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
