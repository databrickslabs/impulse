"""
Small but meaningful MDF4 sample files for the unit tests.

The files are committed under ``tests/data/mdf_samples/`` and were produced once
by ``tests/data/mdf_samples/generate_samples.py``. The tests themselves have no
dependency on any third-party MDF library.

Four sample files are exposed via :func:`sample_mdf_dir`:
  - sample_a.mf4 : uncompressed (##DT data blocks)
  - sample_b.mf4 : compressed   (##DZ data blocks)
  - sample_c.mf4 : linear CC on one channel (phys = 2*raw + 10)
  - sample_d.mf4 : uint16 + int32 integer signals

sample_a / sample_b contain two channel groups so the tests exercise
grouping/coalescing, masters, and multi-file behaviour:
  group 0 (100 samples @ 10 Hz):
    - "Speed"      km/h   float64  monotonic ramp        (all-distinct -> RLE barely compresses)
    - "Gear"       (none) int32    piecewise-constant     (compresses well under RLE)
  group 1 (40 samples @ 5 Hz):
    - "EngineTemp" degC   float64  constant runs          (compresses under RLE)

A known header start time is set so the absolute_time path has something to add,
and one channel carries an XML comment so md_comment is populated.

``EXPECTED_SIGNALS`` holds the exact (timestamps, physical values) each file was
generated from, so the reader can be validated against known ground truth.
Keep it in sync with ``generate_samples.py``.
"""

import datetime
import os

import numpy as np

SAMPLES_DIR = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "..", "..", "data", "mdf_samples")
)
SAMPLE_FILES = ["sample_a.mf4", "sample_b.mf4", "sample_c.mf4", "sample_d.mf4"]

# Naive UTC start time stored in each file's HD block.
START_TIME = datetime.datetime(2024, 3, 1, 12, 30, 15, 500000)


def _expected_signals():
    t0 = np.arange(100) * 0.1
    gear = np.zeros(100)
    gear[20:60] = 2
    gear[60:] = 4
    t1 = np.arange(40) * 0.2
    temp = np.full(40, 20.0)
    temp[10:25] = 21.5
    temp[25:] = 19.0
    two_groups = {
        "Speed": (t0, t0 * 2.0),
        "Gear": (t0, gear),
        "EngineTemp": (t1, temp),
    }
    t_cc = np.arange(10) * 0.1
    t_int = np.arange(20) * 0.05
    return {
        "sample_a.mf4": two_groups,
        "sample_b.mf4": two_groups,
        "sample_c.mf4": {"Scaled": (t_cc, 2.0 * np.arange(10) + 10.0)},
        "sample_d.mf4": {
            "UInt16Ramp": (t_int, np.arange(20, dtype=np.float64)),
            "Int32Signed": (t_int, np.arange(-10, 10, dtype=np.float64)),
        },
    }


# {filename: {channel_name: (timestamps, physical_values)}}
EXPECTED_SIGNALS = _expected_signals()


def sample_mdf_dir():
    """Return (directory, sorted_filenames) of the committed sample MDF files."""
    return SAMPLES_DIR, list(SAMPLE_FILES)
