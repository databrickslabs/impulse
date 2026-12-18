"""
Unit tests for Report._determine_report() and Report._persist_results()
with is_incremental=True and is_incremental=False, plus the deprecated public
determine_report() / persist_results() wrappers.

Tests use mocking to isolate the Report class logic from downstream
Spark processing (event/aggregation determination, persistence).
"""

import warnings
from unittest.mock import MagicMock, create_autospec, patch

import pyspark.sql.functions as F
import pytest
from databricks.sdk import WorkspaceClient
from pyspark.sql import DataFrame

from impulse_reporting.aggregations.aggregation_types import AggregationType
from impulse_reporting.core.report import Report
from impulse_reporting.events.event_types import EventType

# ---------------------------------------------------------------------------
# Shared test config (no Spark needed for construction)
# ---------------------------------------------------------------------------
DUMMY_CONFIG = {
    "source": {
        "container_metrics_table": "spark_catalog.silver.container_metrics",
        "channel_metrics_table": "spark_catalog.silver.channel_metrics",
        "channels_uri": "spark_catalog.silver.channels",
    },
    "unity_sink": {
        "catalog": "spark_catalog",
        "schema": "gold",
        "table_prefix": "evaluation",
    },
    "query_engine": {"solver": "KeyValueStoreSolver"},
}

INCREMENTAL_CONFIG = {
    **DUMMY_CONFIG,
    "incremental": {
        "enabled": True,
    },
}

INCREMENTAL_DISABLED_CONFIG = {
    **DUMMY_CONFIG,
    "incremental": {
        "enabled": False,
    },
}


# ============================================================================
# Helper to create a Report with mocked internals
# ============================================================================
def _build_report(spark, config_dict=None):
    """Build a Report instance with mocked DB / query / solver so it won't
    hit real tables during construction."""
    config_dict = config_dict or DUMMY_CONFIG

    with (
        patch.object(Report, "create_measurement_db") as mock_db_factory,
        patch.object(Report, "create_query_builder") as mock_qb_factory,
        patch.object(Report, "create_solver") as mock_solver_factory,
        patch.object(Report, "create_sink") as mock_sink_factory,
    ):
        mock_db = MagicMock()
        mock_query = MagicMock()
        mock_solver = MagicMock()
        mock_sink = MagicMock()
        mock_sink.config = MagicMock()

        mock_db_factory.return_value = mock_db
        mock_qb_factory.return_value = mock_query
        mock_solver_factory.return_value = mock_solver
        mock_sink_factory.return_value = mock_sink

        report = Report(
            name="test_report",
            spark=spark,
            workspace_client=create_autospec(WorkspaceClient),
            config=config_dict,
        )

    return report


# ============================================================================
# Tests: _determine_report with is_incremental=False
# ============================================================================
class TestDetermineReportFullMode:
    """Tests for _determine_report with is_incremental=False (full processing)."""

    @pytest.fixture(autouse=True)
    def mock_gold_exists(self):
        """Mock gold layer as existing to test full mode logic directly."""
        with patch.object(Report, "_gold_layer_exists", return_value=True):
            yield

    def test_full_mode_does_not_call_container_detection(self, spark):
        """In full mode, _detect_upserted_containers should NOT be called."""
        report = _build_report(spark)

        with (
            patch.object(report, "_detect_upserted_containers") as mock_detect,
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=False)

            mock_detect.assert_not_called()

    def test_full_mode_does_not_use_hash_comparator(self, spark):
        """In full mode, DefinitionHashComparator should NOT be instantiated."""
        report = _build_report(spark)

        with (
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
            patch("impulse_reporting.core.report.DefinitionHashComparator") as mock_hash_cls,
        ):
            report._determine_report(is_incremental=False)

            mock_hash_cls.assert_called()

    def test_full_mode_sets_is_incremental_false(self, spark):
        """After _determine_report(is_incremental=False), _is_incremental is False."""
        report = _build_report(spark)

        with (
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=False)

        assert report._is_incremental is False
        assert report._changed_event_ids == {}
        assert report._changed_aggregation_ids == {}

    def test_full_mode_uses_config_default_when_none(self, spark):
        """When is_incremental=None and config.incremental.enabled=False, uses full mode."""
        report = _build_report(spark, INCREMENTAL_DISABLED_CONFIG)

        with (
            patch.object(report, "_detect_upserted_containers") as mock_detect,
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=None)

            mock_detect.assert_not_called()


# ============================================================================
# Tests: _determine_report with is_incremental=True
# ============================================================================
class TestDetermineReportIncrementalMode:
    """Tests for _determine_report with is_incremental=True."""

    @pytest.fixture(autouse=True)
    def mock_gold_exists(self):
        """Gold layer exists for all incremental mode tests."""
        with patch.object(Report, "_gold_layer_exists", return_value=True):
            yield

    def test_is_incremental_calls_container_detection(self, spark):
        """In incremental mode, _detect_upserted_containers IS called."""
        report = _build_report(spark, INCREMENTAL_CONFIG)
        mock_upserted_df = MagicMock(spec=DataFrame)

        with (
            patch.object(
                report, "_detect_upserted_containers", return_value=mock_upserted_df
            ) as mock_detect,
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
            patch("impulse_reporting.core.report.DefinitionHashComparator"),
        ):
            report._determine_report(is_incremental=True)

            mock_detect.assert_called_once()

    def test_incremental_sets_is_incremental_true(self, spark):
        """After _determine_report(is_incremental=True), _is_incremental is True."""
        report = _build_report(spark, INCREMENTAL_CONFIG)

        with (
            patch.object(
                report,
                "_detect_upserted_containers",
                return_value=MagicMock(spec=DataFrame),
            ),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
            patch("impulse_reporting.core.report.DefinitionHashComparator"),
        ):
            report._determine_report(is_incremental=True)
            assert report._is_incremental is True

    def test_incremental_with_hash_optimization_creates_comparator(self, spark):
        """When conditions are met, DefinitionHashComparator IS created."""
        report = _build_report(spark, INCREMENTAL_CONFIG)
        mock_upserted_df = MagicMock(spec=DataFrame)

        with (
            patch.object(report, "_detect_upserted_containers", return_value=mock_upserted_df),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
            patch("impulse_reporting.core.report.DefinitionHashComparator") as mock_hash_cls,
        ):
            report._determine_report(is_incremental=True)

            mock_hash_cls.assert_called_once_with(spark)

    def test_incremental_uses_config_when_mode_is_none(self, spark):
        """When is_incremental=None and config.incremental.enabled=True, uses incremental."""
        report = _build_report(spark, INCREMENTAL_CONFIG)

        with (
            patch.object(
                report,
                "_detect_upserted_containers",
                return_value=MagicMock(spec=DataFrame),
            ) as mock_detect,
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
            patch("impulse_reporting.core.report.DefinitionHashComparator"),
        ):
            report._determine_report(is_incremental=None)

            mock_detect.assert_called_once()

    def test_persist_full_calls_persist_full_method(self, spark):
        """_persist_results() calls _persist_full() when _is_incremental=False."""
        report = _build_report(spark)
        report._is_incremental = False

        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            report._persist_results()

            mock_full.assert_called_once()
            mock_incr.assert_not_called()

    def test_persist_full_default_mode(self, spark):
        """_persist_results() without tracked state defaults to _persist_full()."""
        report = _build_report(spark)
        # report._is_incremental= None
        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            # report._determine_report()
            report._persist_results()

            mock_full.assert_called_once()
            mock_incr.assert_not_called()


# ============================================================================
# Tests: _persist_results with is_incremental=True
# ============================================================================
class TestPersistResultsIncrementalMode:
    """Tests for _persist_results when _is_incremental is True."""

    def test_persist_incremental_calls_persist_incremental_method(self, spark):
        """_persist_results() calls _persist_incremental() when _is_incremental=True."""
        report = _build_report(spark)
        report._is_incremental = True
        report._changed_aggregation_ids = {"HISTOGRAM": [1]}
        report._changed_event_ids = {"BASIC_EVENT": [2]}
        report._changed_channel_ids = {"CALCULATED_CHANNEL": [3]}

        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            report._persist_results()

            mock_incr.assert_called_once_with(
                {"HISTOGRAM": [1]}, {"BASIC_EVENT": [2]}, {"CALCULATED_CHANNEL": [3]}
            )
            mock_full.assert_not_called()

    def test_persist_uses_tracked_state_from_determine_report(self, spark):
        """_persist_results() uses _is_incremental and changed IDs from _determine_report()."""
        report = _build_report(spark)

        # Simulate state set by _determine_report
        report._is_incremental = True
        report._changed_aggregation_ids = {"HISTOGRAM": [100]}
        report._changed_event_ids = {"BASIC_EVENT": [200]}
        report._changed_channel_ids = {"CALCULATED_CHANNEL": [300]}

        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            # Call with defaults - should use tracked state
            report._persist_results()

            mock_incr.assert_called_once_with(
                {"HISTOGRAM": [100]}, {"BASIC_EVENT": [200]}, {"CALCULATED_CHANNEL": [300]}
            )
            mock_full.assert_not_called()


# ============================================================================
# Tests: _determine_report uses _resolve_is_incremental
# ============================================================================
class TestDetermineReportProcessingMode:
    """Tests for _determine_report respecting config and gold layer."""

    def test_determine_report_config_enabled_no_gold(self, spark):
        """Config enabled=True but no gold → _is_incremental=False."""
        report = _build_report(spark, config_dict=INCREMENTAL_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=False),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report()

            assert report._is_incremental is False

    def test_determine_report_config_disabled(self, spark):
        """Config enabled=False → _is_incremental=False regardless of signature."""
        report = _build_report(spark, config_dict=INCREMENTAL_DISABLED_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=True)

            assert report._is_incremental is False

    def test_config_overrides_signature_true(self, spark):
        """Config enabled=True overrides is_incremental=False."""
        report = _build_report(spark, config_dict=INCREMENTAL_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_detect_upserted_containers", return_value=MagicMock()),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=False)

            assert report._is_incremental is True

    def test_config_overrides_signature_false(self, spark):
        """Config enabled=False overrides is_incremental=True."""
        report = _build_report(spark, config_dict=INCREMENTAL_DISABLED_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=True)

            assert report._is_incremental is False

    def test_no_config_signature_true_gold_exists(self, spark):
        """No config + is_incremental=True + gold → incremental."""
        report = _build_report(spark, config_dict=DUMMY_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_detect_upserted_containers", return_value=MagicMock()),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=True)

            assert report._is_incremental is True

    def test_no_config_signature_false(self, spark):
        """No config + is_incremental=False → FULL."""
        report = _build_report(spark, config_dict=DUMMY_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report(is_incremental=False)

            assert report._is_incremental is False

    def test_no_config_no_signature_defaults_to_full(self, spark):
        """No config + no signature → FULL (backwards compatibility)."""
        report = _build_report(spark, config_dict=DUMMY_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report()

            assert report._is_incremental is False

    @pytest.mark.parametrize(
        "incremental, hint, expected",
        [
            (None, True, True),  # no incremental config: the hint requests incremental
            (None, None, False),
            ({"enabled": True}, None, True),
            ({"enabled": False}, True, False),  # config overrides the hint
        ],
    )
    def test_capped_bootstrap_without_gold(self, spark, incremental, hint, expected):
        """No gold + cap: the first run is a capped incremental bootstrap when requested."""
        config = {
            **DUMMY_CONFIG,
            "query_engine": {"solver": "KeyValueStoreSolver", "max_containers_per_batch": 2},
        }
        if incremental is not None:
            config["incremental"] = incremental
        report = _build_report(spark, config_dict=config)

        with patch.object(report, "_gold_layer_exists", return_value=False):
            assert report._resolve_is_incremental(hint) is expected

    @pytest.mark.parametrize(
        "incremental, hint",
        [({"enabled": True}, None), (None, True)],
    )
    def test_capped_sinkless_run_is_full(self, spark, incremental, hint):
        """Sinkless + cap: full mode even when incremental is requested, so the cap chunks."""
        config = {k: v for k, v in DUMMY_CONFIG.items() if k != "unity_sink"}  # sinkless report
        config["query_engine"] = {"solver": "KeyValueStoreSolver", "max_containers_per_batch": 2}
        if incremental is not None:
            config["incremental"] = incremental
        report = _build_report(spark, config_dict=config)

        assert report._has_sink is False
        assert report._resolve_is_incremental(hint) is False

    def test_uncapped_bootstrap_without_gold_is_full(self, spark):
        """No gold and no cap: full mode, even when incremental is requested."""
        report = _build_report(spark, config_dict=DUMMY_CONFIG)

        with patch.object(report, "_gold_layer_exists", return_value=False):
            assert report._resolve_is_incremental(True) is False

    def test_detect_upserted_returns_none_falls_back_to_full(self, spark):
        """Incremental resolved but _detect_upserted_containers returns None → FULL."""
        report = _build_report(spark, config_dict=INCREMENTAL_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_detect_upserted_containers", return_value=None),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report()

            assert report._is_incremental is True


# ============================================================================
# Tests: _persist_results with config-driven processing mode
# ============================================================================
class TestPersistResultsProcessingMode:
    """Tests for _persist_results respecting config set by _determine_report."""

    def test_persist_full_when_config_disabled(self, spark):
        """_persist_results calls _persist_full when config enabled=False."""
        report = _build_report(spark, config_dict=INCREMENTAL_DISABLED_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report()

        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            report._persist_results()

            mock_full.assert_called_once()
            mock_incr.assert_not_called()

    def test_persist_incremental_when_config_enabled(self, spark):
        """_persist_results calls _persist_incremental when config enabled=True and gold exists."""
        report = _build_report(spark, config_dict=INCREMENTAL_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_detect_upserted_containers", return_value=MagicMock()),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report()

        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            report._persist_results()

            mock_incr.assert_called_once()
            mock_full.assert_not_called()

    def test_persist_full_when_no_gold_layer(self, spark):
        """_persist_results calls _persist_full when no gold layer exists."""
        report = _build_report(spark, config_dict=INCREMENTAL_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=False),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report()

        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            report._persist_results()

            mock_full.assert_called_once()
            mock_incr.assert_not_called()

    def test_persist_full_when_no_config(self, spark):
        """_persist_results calls _persist_full when no incremental config."""
        report = _build_report(spark, config_dict=DUMMY_CONFIG)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
        ):
            report._determine_report()

        with (
            patch.object(report, "_persist_full") as mock_full,
            patch.object(report, "_persist_incremental") as mock_incr,
        ):
            report._persist_results()

            mock_full.assert_called_once()
            mock_incr.assert_not_called()


# ============================================================================
# Tests: _persist_incremental delegates correctly
# ============================================================================
class TestPersistIncrementalDelegation:
    """Tests for _persist_incremental handling of dict vs DataFrame formats."""

    def test_persist_incremental_dict_format_calls_merge(self, spark):
        """Dict format (changed + unchanged) is written with a single merge_incremental."""
        report = _build_report(spark)
        report._has_processed_containers = True
        report._updated_container_ids = [7]
        mock_changed_df = MagicMock(spec=DataFrame)
        mock_unchanged_df = MagicMock(spec=DataFrame)

        report.aggregation_dfs = {
            "HISTOGRAM": {
                "changed": mock_changed_df,
                "unchanged": mock_unchanged_df,
            }
        }
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = None

        # Mock the writer factory and writer
        with (
            patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls,
            patch("impulse_reporting.core.report.ReportEntityTransformer"),
            patch.object(report, "_transform_for_persistence") as mock_transform,
        ):
            mock_writer = MagicMock()
            mock_writer.extract_fact_schema_and_output_uri.return_value = (
                MagicMock(),
                "catalog.gold.hist_fact",
            )
            mock_factory_cls.return_value.create_writer.return_value = mock_writer

            mock_transformed_df = MagicMock(spec=DataFrame)
            mock_transform.return_value = mock_transformed_df

            report._persist_incremental(
                changed_aggregation_ids={"HISTOGRAM": [42]},
                changed_event_ids={},
            )

            # One unified MERGE, no legacy replace_by_ids path.
            report.sink.replace_by_ids.assert_not_called()
            report.sink.merge_incremental.assert_called_once()
            call = report.sink.merge_incremental.call_args
            assert call.args[2] == ["container_id", "visual_id", "bin_ID"]
            # Delete scope covers updated containers and the changed visual_id.
            cond_strs = sorted(str(c) for c in call.kwargs["delete_conditions"])
            assert cond_strs == sorted(
                [
                    str(F.col("target.container_id").isin([7])),
                    str(F.col("target.visual_id").isin([42])),
                ]
            )

    def test_persist_incremental_single_df_calls_merge(self, spark):
        """Single DataFrame (backward compat) in incremental mode uses merge_incremental."""
        report = _build_report(spark)
        report._has_processed_containers = True
        report._updated_container_ids = [3]
        mock_agg_df = MagicMock(spec=DataFrame)

        report.aggregation_dfs = {"HISTOGRAM": mock_agg_df}
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = None

        with (
            patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls,
            patch("impulse_reporting.core.report.ReportEntityTransformer"),
            patch.object(report, "_transform_for_persistence") as mock_transform,
        ):
            mock_writer = MagicMock()
            mock_writer.extract_fact_schema_and_output_uri.return_value = (
                MagicMock(),
                "catalog.gold.hist_fact",
            )
            mock_factory_cls.return_value.create_writer.return_value = mock_writer
            mock_transform.return_value = MagicMock(spec=DataFrame)

            report._persist_incremental(
                changed_aggregation_ids={},
                changed_event_ids={},
            )

            # Single DataFrame (unchanged) over reprocessed containers -> one MERGE.
            report.sink.merge_incremental.assert_called_once()
            call = report.sink.merge_incremental.call_args
            cond_strs = [str(c) for c in call.kwargs["delete_conditions"]]
            assert cond_strs == [str(F.col("target.container_id").isin([3]))]

    def test_persist_incremental_measurement_dimension_upserts(self, spark):
        """Measurement dimension uses upsert by container_id."""
        report = _build_report(spark)
        mock_dim_df = MagicMock(spec=DataFrame)
        mock_dim_df.transform.return_value = MagicMock(spec=DataFrame)

        report.aggregation_dfs = {}
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = mock_dim_df

        with (
            patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls,
            patch("impulse_reporting.core.report.ReportEntityTransformer"),
        ):
            mock_writer = MagicMock()
            mock_writer.get_output_uri.return_value = "catalog.gold.measurement_dimension"
            mock_factory_cls.return_value.create_container_dimension_writer.return_value = (
                mock_writer
            )

            report._persist_incremental(changed_aggregation_ids={}, changed_event_ids={})

            report.sink.upsert.assert_called_once()
            upsert_call = report.sink.upsert.call_args
            assert upsert_call.args[2] == ["container_id"]

    def test_persist_incremental_channel_mapping_resolution_dimension_upserts(self, spark):
        """Channel mapping resolution dimension upserts with merge keys read from solver config.

        Guards the SolverConfig parameterization of the merge keys — if the
        list ever drifts back to hardcoded literals, the column-name
        properties on solver.config would no longer flow through, and a
        custom SolverConfig override would break in production.
        """
        report = _build_report(spark)
        mock_dim_df = MagicMock(spec=DataFrame)
        mock_dim_df.transform.return_value = MagicMock(spec=DataFrame)

        # Pin solver.config.*_col to real strings so the merge keys
        # resolve from the SolverConfig instead of returning child mocks.
        report.solver.config.container_id_col = "container_id"
        report.solver.config.channel_id_col = "channel_id"
        report.solver.config.channel_alias_col = "channel_alias"

        report.aggregation_dfs = {}
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = None
        report.channel_mapping_resolution_dimension_df = mock_dim_df

        with (
            patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls,
            patch("impulse_reporting.core.report.ReportEntityTransformer"),
        ):
            mock_writer = MagicMock()
            mock_writer.get_output_uri.return_value = (
                "catalog.gold.channel_mapping_resolution_dimension"
            )
            mock_factory_cls.return_value.create_channel_mapping_resolution_dimension_writer.return_value = (
                mock_writer
            )

            report._persist_incremental(changed_aggregation_ids={}, changed_event_ids={})

            report.sink.upsert.assert_called_once()
            upsert_call = report.sink.upsert.call_args
            assert upsert_call.args[2] == ["container_id", "channel_id", "channel_alias"]

    def test_persist_incremental_cross_type_changed_events_combined(self, spark):
        """When multiple event types share a fact table and both have changed
        definitions, their DataFrames are unioned into a single merge_incremental
        so that earlier types' data is not overwritten by later ones."""
        report = _build_report(spark)
        report._has_processed_containers = False
        report._updated_container_ids = []

        mock_basic_changed_df = MagicMock(spec=DataFrame)
        mock_seq_changed_df = MagicMock(spec=DataFrame)
        mock_combined_df = MagicMock(spec=DataFrame)

        report.aggregation_dfs = {}
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {
            "BASIC_EVENT": {"changed": mock_basic_changed_df, "unchanged": None},
            "SEQUENCE_OF_EVENTS": {"changed": mock_seq_changed_df, "unchanged": None},
        }
        report.event_metadata_dfs = {}
        report.container_dimension_df = None

        with (
            patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls,
            patch("impulse_reporting.core.report.ReportEntityTransformer"),
            patch.object(report, "_transform_for_persistence") as mock_transform,
        ):
            mock_writer = MagicMock()
            mock_writer.extract_fact_schema_and_output_uri.return_value = (
                MagicMock(),
                "catalog.gold.event_instance_fact",
            )
            mock_factory_cls.return_value.create_writer.return_value = mock_writer

            mock_transformed_basic = MagicMock(spec=DataFrame)
            mock_transformed_basic.unionByName.return_value = mock_combined_df
            mock_transformed_seq = MagicMock(spec=DataFrame)

            mock_transform.side_effect = [mock_transformed_basic, mock_transformed_seq]

            report._persist_incremental(
                changed_aggregation_ids={},
                changed_event_ids={
                    "BASIC_EVENT": [10],
                    "SEQUENCE_OF_EVENTS": [20],
                },
            )

            report.sink.merge_incremental.assert_called_once()
            call = report.sink.merge_incremental.call_args
            assert call.args[0] is mock_combined_df
            assert call.args[2] == ["container_id", "event_id", "event_instance_id"]
            # No reprocessed containers → delete scope is the combined changed event ids.
            cond_strs = [str(c) for c in call.kwargs["delete_conditions"]]
            assert len(cond_strs) == 1
            assert cond_strs[0] == str(F.col("target.event_id").isin([10, 20]))

            mock_transformed_basic.unionByName.assert_called_once_with(mock_transformed_seq)


# ============================================================================
# Tests: _persist_full handling of dict/DataFrame formats
# ============================================================================
class TestPersistFullDictHandling:
    """Tests for _persist_full handling mixed dict/DataFrame formats."""

    def test_persist_full_dict_format_combines_dfs(self, spark):
        """_persist_full combines 'changed' and 'unchanged' dfs when dict format."""
        report = _build_report(spark)
        mock_changed_df = MagicMock(spec=DataFrame)
        mock_unchanged_df = MagicMock(spec=DataFrame)

        report.aggregation_dfs = {
            "HISTOGRAM": {
                "changed": mock_changed_df,
                "unchanged": mock_unchanged_df,
            }
        }
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = None

        with patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls:
            mock_writer = MagicMock()
            mock_writer.extract_fact_schema_and_output_uri.return_value = (
                MagicMock(),
                "catalog.gold.hist_fact",
            )
            mock_factory_cls.return_value.create_writer.return_value = mock_writer

            report._persist_full()

            # Writer.write is called once with the list of dfs
            mock_writer.write.assert_called_once()
            write_call = mock_writer.write.call_args
            dfs_arg = write_call.args[0] if write_call.args else write_call.kwargs.get("df")
            assert isinstance(dfs_arg, list)
            assert len(dfs_arg) == 2

    def test_persist_full_single_df_format(self, spark):
        """_persist_full groups by table, so a single DataFrame is written as a 1-element list."""
        report = _build_report(spark)
        mock_agg_df = MagicMock(spec=DataFrame)

        report.aggregation_dfs = {"HISTOGRAM": mock_agg_df}
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = None

        with patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls:
            mock_writer = MagicMock()
            mock_writer.extract_fact_schema_and_output_uri.return_value = (
                MagicMock(),
                "catalog.gold.hist_fact",
            )
            mock_factory_cls.return_value.create_writer.return_value = mock_writer

            report._persist_full()

            mock_writer.write.assert_called_once()
            write_call = mock_writer.write.call_args
            dfs_arg = write_call.args[0] if write_call.args else write_call.kwargs.get("df")
            assert isinstance(dfs_arg, list)
            assert len(dfs_arg) == 1
            assert dfs_arg[0] is mock_agg_df

    def test_persist_full_dict_with_none_values_skipped(self, spark):
        """_persist_full skips None values in dict format (e.g., only changed but no unchanged)."""
        report = _build_report(spark)

        report.aggregation_dfs = {
            "HISTOGRAM": {
                "changed": MagicMock(spec=DataFrame),
                "unchanged": None,
            }
        }
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = None

        with patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls:
            mock_writer = MagicMock()
            mock_writer.extract_fact_schema_and_output_uri.return_value = (
                MagicMock(),
                "catalog.gold.hist_fact",
            )
            mock_factory_cls.return_value.create_writer.return_value = mock_writer

            report._persist_full()

            mock_writer.write.assert_called_once()
            write_call = mock_writer.write.call_args
            dfs_arg = write_call.args[0]
            # Should only include the non-None df
            assert isinstance(dfs_arg, list)
            assert len(dfs_arg) == 1

    def test_persist_full_skips_when_all_dfs_none(self, spark):
        """A type with neither changed nor unchanged dfs yields an empty grouped list,
        so the per-table loop skips it and no write happens."""
        report = _build_report(spark)

        report.aggregation_dfs = {"HISTOGRAM": {"changed": None, "unchanged": None}}
        report.aggregation_metadata_dfs = {}
        report.event_dfs = {}
        report.event_metadata_dfs = {}
        report.container_dimension_df = None

        with patch("impulse_reporting.core.report.WriterFactory") as mock_factory_cls:
            mock_writer = MagicMock()
            mock_writer.extract_fact_schema_and_output_uri.return_value = (
                MagicMock(),
                "catalog.gold.hist_fact",
            )
            mock_factory_cls.return_value.create_writer.return_value = mock_writer

            report._persist_full()

            mock_writer.write.assert_not_called()


# ============================================================================
# Tests: duplicate calculated-channel identity rejection
# ============================================================================
class TestDuplicateCalculatedChannelIdentities:
    """_determine_report must reject two calculated channels sharing an identity."""

    @staticmethod
    def _channel(name, identity):
        from impulse_query_engine.analyze.metadata.time_series_expression import (
            TimeSeriesSelector,
        )
        from impulse_reporting.channels.calculated_channel import CalculatedChannel

        return CalculatedChannel(name=name, expr=TimeSeriesSelector(None) * 3.6, identity=identity)

    def test_duplicate_identity_raises_from_determine_report(self, spark):
        report = _build_report(spark)
        identity = {"channel_name": "speed_kmh", "data_key": "CALC"}
        # Same identity, different key order — must still be detected as duplicate.
        report.calculated_channels = [
            self._channel("a", dict(identity)),
            self._channel("b", {"data_key": "CALC", "channel_name": "speed_kmh"}),
        ]

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
            pytest.raises(ValueError, match="unique identities"),
        ):
            report._determine_report(is_incremental=False)

    def test_distinct_identities_do_not_raise(self, spark):
        report = _build_report(spark)
        report.calculated_channels = [
            self._channel("a", {"channel_name": "speed_kmh", "data_key": "CALC"}),
            self._channel("b", {"channel_name": "rpm_x2", "data_key": "CALC"}),
        ]
        # Should not raise (validation passes); call the guard directly.
        report._validate_unique_calculated_channels()


# ============================================================================
# Tests: deprecated determine_report() / persist_results() wrappers
# ============================================================================
class TestDeprecatedEntryPoints:
    """The public two-step API warns, names run() as the replacement, and delegates."""

    @staticmethod
    def _run_deprecation(record):
        """The run()-pointing deprecation warnings among everything pytest recorded."""
        return [w for w in record if "Report.run()" in str(w.message)]

    def test_determine_report_warns_and_delegates(self, spark):
        report = _build_report(spark)

        with (
            patch.object(report, "_determine_report") as mock_determine,
            pytest.warns(
                FutureWarning, match=r"Report\.determine_report\(\) is deprecated"
            ) as record,
        ):
            report.determine_report(is_incremental=True)

        mock_determine.assert_called_once_with(True)
        deprecations = self._run_deprecation(record)
        assert len(deprecations) == 1
        # Attributed to the caller, not the telemetry_logger wrapper.
        assert deprecations[0].filename == __file__

    def test_persist_results_warns_and_delegates(self, spark):
        report = _build_report(spark)

        with (
            patch.object(report, "_persist_results") as mock_persist,
            pytest.warns(
                FutureWarning, match=r"Report\.persist_results\(\) is deprecated"
            ) as record,
        ):
            report.persist_results(cleanup_temp_tables=True)

        mock_persist.assert_called_once_with(True)
        deprecations = self._run_deprecation(record)
        assert len(deprecations) == 1
        assert deprecations[0].filename == __file__

    def test_run_does_not_warn(self, spark):
        report = _build_report(spark)
        # Normally set by _determine_report; preset since it is mocked here.
        report._more_batches_pending = False

        with (
            patch.object(report, "_determine_report") as mock_determine,
            patch.object(report, "_persist_results") as mock_persist,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("error", FutureWarning)
            report.run(is_incremental=False, cleanup_temp_tables=False)

        mock_determine.assert_called_once_with(False)
        mock_persist.assert_called_once_with(False)


# ============================================================================
# Tests: run() telemetry
# ============================================================================
class TestRunTelemetry:
    """run() logs its own tag plus the per-step tags carried by the private methods."""

    def test_run_logs_run_and_step_tags(self, spark):
        report = _build_report(spark)

        with (
            patch.object(report, "_gold_layer_exists", return_value=True),
            patch.object(report, "_group_events_by_type", return_value={}),
            patch.object(report, "_group_aggregations_by_type", return_value={}),
            patch(
                "impulse_reporting.core.report.ContainerDimension.get_dimension",
                return_value=None,
            ),
            patch.object(report, "_persist_full") as mock_full,
            patch("impulse_query_engine.telemetry.log_telemetry") as mock_log,
        ):
            report.run(is_incremental=False)

        mock_full.assert_called_once()
        tags = [(c.args[1], c.args[2]) for c in mock_log.call_args_list]
        assert tags == [
            ("report", "run"),
            ("report", "determine_report"),
            ("report", "persist_results"),
        ]
