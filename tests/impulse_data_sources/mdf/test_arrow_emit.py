"""Integration tests for impulse_data_sources.mdf.arrow_emit decode paths."""

import os
import struct
from collections import defaultdict

import numpy as np
import pytest

from impulse_data_sources.mdf.arrow_emit import _rle_compress_chunk, _rle_flush
from impulse_data_sources.mdf.bin_packer import plan_stripes_for_file
from impulse_data_sources.mdf.datasources import MdfSignalsReader
from impulse_data_sources.mdf.udf_helpers import (
    convert_spec_to_arrow_batches,
    convert_stripe_spec_to_arrow_batches,
)
from ._block_fixtures import build_dl_file, make_dt_block, rewrite_with_split_blocks
from ._mdf_samples import EXPECTED_SIGNALS, sample_mdf_dir


def _read_signals(opts):
    reader = MdfSignalsReader(opts)
    cols = defaultdict(list)
    for p in reader.partitions():
        for b in reader.read(p):
            for name in b.schema.names:
                cols[name].append(b.column(name).to_numpy(zero_copy_only=False))
    return {n: (np.concatenate(v) if v else np.array([])) for n, v in cols.items()}


def _by_channel(cols):
    out = defaultdict(lambda: {"time": [], "value": []})
    for i, cid in enumerate(cols["channel_id"]):
        k = int(cid)
        out[k]["time"].append(float(cols["time"][i]))
        out[k]["value"].append(float(cols["value"][i]))
    return out


class TestStripeParity:
    @pytest.mark.parametrize("fname", ["sample_a.mf4", "sample_b.mf4"])
    def test_stripe_matches_group_mode(self, fname):
        d, files = sample_mdf_dir()
        if fname not in files:
            pytest.skip("no sample")
        base = {"path": d, "files": fname, "target_partition_mb": "16", "stripe_target_mb": "2"}
        group = _by_channel(_read_signals({**base, "partitioning": "group"}))
        stripe = _by_channel(_read_signals({**base, "partitioning": "stripe"}))
        assert set(group) == set(stripe)
        for cid in group:
            gt = np.array(group[cid]["time"])
            st = np.array(stripe[cid]["time"])
            np.testing.assert_allclose(np.sort(gt), np.sort(st), rtol=1e-5)
            g_order = np.argsort(group[cid]["time"])
            s_order = np.argsort(stripe[cid]["time"])
            gv = np.array(group[cid]["value"])[g_order]
            sv = np.array(stripe[cid]["value"])[s_order]
            assert ((gv == sv) | (np.isnan(gv) & np.isnan(sv))).all()


def _channel_names(path):
    from impulse_data_sources.mdf.mdf4_reader import MDF4Reader

    org = MDF4Reader(path).scan_channels_organized()
    return {
        org["channel_id_map"][(ch.group_idx, ch.channel_idx)]: ch.channel_name
        for ch in org["signal_channels"]
    }


class TestStripeBlockBoundaries:
    """Records that continue from one data block into the next (allowed by MDF4)."""

    # 37 bytes is not a multiple of any record size in the samples (20 and 16), so
    # almost every block boundary falls mid-record.
    CHUNK = 37

    @pytest.fixture(params=["sample_a.mf4", "sample_b.mf4"])
    def split_file(self, request, tmp_path):
        d, _ = sample_mdf_dir()
        dst = tmp_path / request.param
        rewrite_with_split_blocks(os.path.join(d, request.param), str(dst), self.CHUNK)
        return dst

    @pytest.mark.parametrize("partitioning", ["group", "stripe"])
    def test_values_match_expected(self, split_file, partitioning):
        opts = {
            "path": str(split_file.parent),
            "files": split_file.name,
            "partitioning": partitioning,
            "stripe_target_mb": "0.001",  # ~1 KB stripes -> many stripes per file
        }
        got = _by_channel(_read_signals(opts))
        names = _channel_names(str(split_file))
        expected = EXPECTED_SIGNALS[split_file.name]
        assert {names[c] for c in got} == set(expected)
        for cid, cols in got.items():
            exp_t, exp_v = expected[names[cid]]
            order = np.argsort(cols["time"])
            np.testing.assert_allclose(np.array(cols["time"])[order], exp_t, rtol=1e-9)
            np.testing.assert_allclose(np.array(cols["value"])[order], exp_v, rtol=1e-9)

    def test_stripes_cut_only_on_record_boundaries(self, split_file):
        specs = plan_stripes_for_file(str(split_file), stripe_target_mb=0.001)
        assert len(specs) > 1
        for spec in specs:
            for gidx, meta in spec["groups"].items():
                first = min(
                    (sb for sb in spec["subblocks"] if str(sb["group_idx"]) == gidx),
                    key=lambda sb: sb["seq"],
                )
                assert first["byte_start"] % meta["record_size"] == 0

    def test_unsorted_group_kept_in_one_stripe(self, split_file, monkeypatch):
        import impulse_data_sources.mdf.mdf_decode as mdf_decode

        monkeypatch.setattr(
            mdf_decode,
            "unsorted_fields_from_ctx",
            lambda *_a, **_k: {"rec_id_size": 1, "record_id": 1, "cg_record_sizes": {}},
        )
        specs = plan_stripes_for_file(str(split_file), stripe_target_mb=0.001)
        owners = defaultdict(set)
        for i, spec in enumerate(specs):
            for sb in spec["subblocks"]:
                owners[sb["group_idx"]].add(i)
        assert owners and all(len(v) == 1 for v in owners.values())

    def test_misaligned_run_start_resyncs_to_record_boundary(self, tmp_path):
        # Stream bytes [24, 64) of 4 (t, v) records of 16 bytes, as if the block
        # holding bytes [0, 24) had failed to decompress: the 8 bytes of record 1
        # are skipped and decoding resumes at record 2.
        rec = b"".join(struct.pack("<dd", float(i), 100.0 + i) for i in range(4))
        path = tmp_path / "tail.mf4"
        path.write_bytes(make_dt_block(rec[24:]))
        field = {"bit_offset": 0, "bit_count": 64, "data_type": 4, "cc_type": -1, "cc_params": []}
        master = {**field, "byte_offset": 0, "channel_type": 2}
        sig = {**field, "byte_offset": 8, "channel_type": 0, "channel_id": 7, "cn_flags": 0}
        spec = {
            "file_path": str(path),
            "byte_start": 0,
            "byte_end": path.stat().st_size,
            "groups": {"0": {"record_size": 16, "master_info": master, "channels": [sig]}},
            "subblocks": [
                {
                    "group_idx": 0,
                    "abs_off": 0,
                    "on_disk_len": path.stat().st_size,
                    "seq": 1,
                    "byte_start": 24,
                    "byte_len": 40,
                    "rec_start": 1,
                    "rec_count": 3,
                }
            ],
        }
        batches = list(convert_stripe_spec_to_arrow_batches(spec))
        assert [b.column("time").to_pylist() for b in batches] == [[2.0, 3.0]]
        assert [b.column("value").to_pylist() for b in batches] == [[102.0, 103.0]]

    def test_gap_in_run_drops_partial_record_and_warns(self, tmp_path, caplog):
        # seq 0 ends mid-record and seq 1 is missing, so the run restarts at seq 2:
        # the dangling half-record is dropped (with a warning), not mis-joined.
        rec = b"".join(struct.pack("<dd", float(i), 100.0 + i) for i in range(4))
        b0, b2 = make_dt_block(rec[:24]), make_dt_block(rec[40:])
        path = tmp_path / "gap.mf4"
        path.write_bytes(b0 + b2)
        field = {"bit_offset": 0, "bit_count": 64, "data_type": 4, "cc_type": -1, "cc_params": []}
        master = {**field, "byte_offset": 0, "channel_type": 2}
        sig = {**field, "byte_offset": 8, "channel_type": 0, "channel_id": 7, "cn_flags": 0}
        sb = {"group_idx": 0, "rec_start": 0, "rec_count": 0}
        spec = {
            "file_path": str(path),
            "byte_start": 0,
            "byte_end": len(b0) + len(b2),
            "groups": {"0": {"record_size": 16, "master_info": master, "channels": [sig]}},
            "subblocks": [
                {**sb, "abs_off": 0, "on_disk_len": len(b0), "seq": 0, "byte_start": 0},
                {**sb, "abs_off": len(b0), "on_disk_len": len(b2), "seq": 2, "byte_start": 40},
            ],
        }
        with caplog.at_level("WARNING", logger="impulse_data_sources.mdf.convert"):
            batches = list(convert_stripe_spec_to_arrow_batches(spec))
        assert [t for b in batches for t in b.column("time").to_pylist()] == [0.0, 3.0]
        assert "dropping 8-byte partial record" in caplog.text

        spec["groups"]["0"]["record_size"] = 0
        assert list(convert_stripe_spec_to_arrow_batches(spec)) == []


class TestStripePlanningIO:
    def test_planning_reads_only_block_headers(self, tmp_path, monkeypatch):
        # Pad the file with 8 MB the planner has no reason to touch. The old
        # planner loaded the whole file on the driver.
        d, _ = sample_mdf_dir()
        path = tmp_path / "padded.mf4"
        with open(os.path.join(d, "sample_a.mf4"), "rb") as fh:
            path.write_bytes(fh.read() + b"\x00" * (8 * 1024 * 1024))

        import builtins
        import impulse_data_sources.mdf.bin_packer as bin_packer
        import impulse_data_sources.mdf.mdf4_reader as mdf4_reader

        read_bytes = []

        class _CountingFile:
            def __init__(self, fh):
                self._fh = fh

            def read(self, *a):
                data = self._fh.read(*a)
                read_bytes.append(len(data))
                return data

            def __getattr__(self, name):
                return getattr(self._fh, name)

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                self._fh.close()

        def _counting_open(*a, **k):
            return _CountingFile(builtins.open(*a, **k))

        for mod in (bin_packer, mdf4_reader):
            monkeypatch.setattr(mod, "open", _counting_open, raising=False)
        specs = plan_stripes_for_file(str(path))
        assert specs
        assert sum(read_bytes) < 64 * 1024
        assert specs == plan_stripes_for_file(str(path), file_bytes=path.read_bytes())


class TestDlRowRangeEmit:
    def test_convert_spec_honors_row_range_on_dl(self):
        records = [struct.pack("<d", float(i)) for i in range(6)]
        blob, dl_addr = build_dl_file(records)
        import tempfile

        fd, path = tempfile.mkstemp(suffix=".mf4")
        os.write(fd, blob)
        os.close(fd)
        try:
            ch = {
                "channel_id": 0,
                "group_idx": 0,
                "channel_idx": 1,
                "sample_count": 6,
                "data_type": 4,
                "bit_offset": 0,
                "byte_offset": 0,
                "bit_count": 64,
                "channel_type": 0,
                "data_block_addr": dl_addr,
                "record_size": 8,
                "master_info": {
                    "byte_offset": 0,
                    "bit_offset": 0,
                    "bit_count": 64,
                    "data_type": 4,
                    "channel_type": 3,
                    "cc_type": -1,
                    "cc_params": [],
                },
                "cn_flags": 0,
                "invalidation_bit_pos": 0,
                "invalidation_bytes": 0,
                "data_bytes": 8,
                "cc_type": -1,
                "cc_params": [],
            }
            spec = {
                "file_path": path,
                "channels": [ch],
                "row_start": 2,
                "row_end": 5,
            }
            batches = list(convert_spec_to_arrow_batches(spec))
            assert batches
            times = batches[0].column("time").to_pylist()
            assert len(times) == 3
            assert times == pytest.approx([2.0, 3.0, 4.0])
        finally:
            os.unlink(path)


class TestRleCrossChunk:
    def test_rle_carry_across_read_chunks(self):
        ts1 = np.array([0.0, 1.0, 2.0])
        vs1 = np.array([5.0, 5.0, 5.0])
        closed1, carry = _rle_compress_chunk(ts1, vs1, None)
        assert closed1 is None
        assert carry is not None

        ts2 = np.array([3.0, 4.0, 5.0])
        vs2 = np.array([5.0, 5.0, 7.0])
        closed2, carry2 = _rle_compress_chunk(ts2, vs2, carry)
        assert closed2 is not None
        t0, t1, v = closed2
        assert len(t0) == 1
        assert t0[0] == pytest.approx(0.0)
        assert t1[0] == pytest.approx(5.0)
        assert v[0] == pytest.approx(5.0)

        flushed = _rle_flush(carry2)
        assert flushed is not None
        ft0, ft1, fv = flushed
        assert fv[-1] == pytest.approx(7.0)
        assert ft1[-1] == pytest.approx(5.0)


class TestStripeDecode:
    def test_convert_stripe_spec_on_sample(self):
        d, files = sample_mdf_dir()
        if not files:
            pytest.skip("no samples")
        path = f"{d}/{files[0]}"
        with open(path, "rb") as fh:
            fb = fh.read()
        specs = plan_stripes_for_file(path, file_bytes=fb, stripe_target_mb=0.001)
        assert specs
        batches = list(convert_stripe_spec_to_arrow_batches(specs[0]))
        assert batches
        assert batches[0].num_rows > 0
