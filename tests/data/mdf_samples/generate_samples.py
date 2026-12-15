"""
One-off generator for the committed MDF4 sample files in this directory.

asammdf is deliberately NOT a repo dependency. The generated ``.mf4`` files are
committed, so the tests never import it. To regenerate, run from the repo root:

    uv run --no-project --with asammdf==8.8.32 --with numpy \
        python tests/data/mdf_samples/generate_samples.py

The signal contents must stay in sync with the expected values in
``tests/impulse_data_sources/mdf/_mdf_samples.py``.
"""

import datetime
import os

import numpy as np
from asammdf import MDF, Signal

OUT_DIR = os.path.dirname(os.path.abspath(__file__))

# Naive UTC start time (stored in the HD block).
START_TIME = datetime.datetime(2024, 3, 1, 12, 30, 15, 500000)


def _build_file(path: str, compression: int) -> None:
    mdf = MDF(version="4.10")

    # Group 0: 100 samples at 10 Hz.
    t0 = (np.arange(100) * 0.1).astype(np.float64)
    speed = Signal(
        samples=(t0 * 2.0),
        timestamps=t0,
        name="Speed",
        unit="km/h",
        comment="<CNcomment><TX>vehicle speed</TX></CNcomment>",
    )
    gear = np.zeros(100, dtype=np.int32)
    gear[20:60] = 2
    gear[60:] = 4
    gear_sig = Signal(samples=gear, timestamps=t0, name="Gear", unit="")
    mdf.append([speed, gear_sig], comment="powertrain")

    # Group 1: 40 samples at 5 Hz, with constant runs (good for RLE).
    t1 = (np.arange(40) * 0.2).astype(np.float64)
    temp = np.full(40, 20.0)
    temp[10:25] = 21.5
    temp[25:] = 19.0
    temp_sig = Signal(samples=temp, timestamps=t1, name="EngineTemp", unit="degC")
    mdf.append([temp_sig], comment="thermal")

    mdf.header.start_time = START_TIME
    mdf.save(path, overwrite=True, compression=compression)
    mdf.close()


def _build_cc_file(path: str) -> None:
    """One group with linear CC: stored raw 0..9 -> physical 10, 12, ..., 28."""
    mdf = MDF(version="4.10")
    t = np.arange(10, dtype=np.float64) * 0.1
    raw = np.arange(10, dtype=np.float64)
    sig = Signal(
        samples=raw,
        timestamps=t,
        name="Scaled",
        unit="V",
        conversion={"a": 2.0, "b": 10.0},
    )
    mdf.append([sig], comment="cc")
    mdf.header.start_time = START_TIME
    mdf.save(path, overwrite=True, compression=0)
    mdf.close()


def _build_int_file(path: str) -> None:
    """Integer dtypes: uint16 ramp and int32 signed counter."""
    mdf = MDF(version="4.10")
    t = np.arange(20, dtype=np.float64) * 0.05
    u16 = Signal(
        samples=np.arange(20, dtype=np.uint16),
        timestamps=t,
        name="UInt16Ramp",
        unit="cnt",
    )
    i32 = Signal(
        samples=np.arange(-10, 10, dtype=np.int32),
        timestamps=t,
        name="Int32Signed",
        unit="cnt",
    )
    mdf.append([u16, i32], comment="ints")
    mdf.header.start_time = START_TIME
    mdf.save(path, overwrite=True, compression=0)
    mdf.close()


def main() -> None:
    _build_file(os.path.join(OUT_DIR, "sample_a.mf4"), compression=0)  # ##DT
    _build_file(os.path.join(OUT_DIR, "sample_b.mf4"), compression=2)  # ##DZ
    _build_cc_file(os.path.join(OUT_DIR, "sample_c.mf4"))
    _build_int_file(os.path.join(OUT_DIR, "sample_d.mf4"))


if __name__ == "__main__":
    main()
