# MDF4 sample files

Small MDF4 files used by the unit tests in `tests/impulse_data_sources/mdf/`.

| File | Contents |
| ---- | -------- |
| `sample_a.mf4` | two channel groups (`Speed`, `Gear` @ 10 Hz; `EngineTemp` @ 5 Hz), uncompressed `##DT` blocks |
| `sample_b.mf4` | same signals as `sample_a.mf4`, compressed `##DZ` blocks |
| `sample_c.mf4` | `Scaled`: linear conversion, physical = 2 * raw + 10 |
| `sample_d.mf4` | `UInt16Ramp` (uint16) and `Int32Signed` (int32) |

The exact signal contents are mirrored as `EXPECTED_SIGNALS` in
`tests/impulse_data_sources/mdf/_mdf_samples.py`, which the tests validate against.

## Regenerating

The files were produced once with `generate_samples.py`. Its MDF writer is not a
repo dependency, so pull it in only for the run (from the repo root):

```bash
uv run --no-project --with asammdf==8.8.32 --with numpy \
    python tests/data/mdf_samples/generate_samples.py
```

Keep `EXPECTED_SIGNALS` in sync if you change the generated signals.
