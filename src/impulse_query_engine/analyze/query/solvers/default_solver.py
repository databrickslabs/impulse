from __future__ import annotations

import dataclasses

import logging
from collections.abc import Iterable
from functools import partial
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column, DataFrame, Window

from impulse_query_engine.analyze.metadata.metric_expression import MetricExpression
from impulse_query_engine.analyze.metadata.tag_expression import TagExpression
from impulse_query_engine.analyze.metadata.time_series_expression import (
    SeriesType,
    SeriesValueType,
    TimeSeriesExpression,
)
from impulse_query_engine.analyze.query.optimizer import (
    CHUNK_ROWS,
    FACTOR_COL,
    RAW_VARIANT,
    VARIANT_COL,
    VARIANTS_COL,
    PushdownContext,
    PushdownPlan,
    PushedNode,
    QueryOptimizer,
    apply_pushdowns,
    codec_for,
    default_rules,
    finish_levels,
    finish_rows,
)
from impulse_query_engine.analyze.query.optimizer.sync import FEEDS_COL
from impulse_query_engine.model.series.points_in_time_series import PointsInTimeSeries
from impulse_query_engine.model.series.sample_series import SampleSeries

from .native_calculated_channels import attach_identity, native_calculated_channel_rows
from .native_solve import native_solve_rows
from .query_solver import QuerySolver
from .series_cache import SeriesCache
from .solver_config import RawEncoder, SolverConfig
from .utils.interval_encoder import IntervalEncoder
from .utils.rle_encoder import RleEncoder
from .utils.window_bounds import with_window_bounds

if TYPE_CHECKING:
    from impulse_query_engine.measurement_db import MeasurementDB

logger = logging.getLogger(__name__)


class TimeSeriesCache(SeriesCache):
    def __init__(
        self,
        pdf,
        col_map: dict[str, str],
        container_tag_cols=None,
        container_metric_cols=None,
        pushed: Iterable[PushedNode] = (),
    ):
        """
        Initialize the TimeSeriesCache.

        Parameters
        ----------
        pdf : pd.DataFrame
            DataFrame containing time series data.  When the column named by
            ``col_map["conv"]`` is present, :meth:`load_blob` multiplies the
            loaded values by that per-channel factor.  All rows of a given
            ``(cid, ch)`` slice are expected to share the same factor.
            The cache takes ownership of *pdf* and **sorts it in place**:
            the caller's frame is reordered by ``(cid, ch, ts)`` and its
            index reset.  The sort makes each channel's rows contiguous,
            which the constructor exploits to build a ``(cid, ch)`` →
            ``(start, stop)`` range index for :meth:`load_blob`.  When *pdf*
            carries the pushdown variant column, rows are additionally keyed
            by variant (raw data is variant ``0``).
        col_map : dict[str, str]
            Mapping with keys ``"cid"``, ``"ch"``, ``"ts"``, ``"te"``,
            ``"val"``, ``"conv"`` to the actual column names in *pdf*.  The
            ``"conv"`` column is optional in *pdf*.  The ``"value_string"`` key
            names the string value column read when :meth:`load_blob` builds a
            string :class:`PointsInTimeSeries`.
        container_tag_cols : list of str, optional
            Columns on *pdf* holding container-level tag values, exposed via
            :attr:`container_tags`.  These are constant per container.
        container_metric_cols : list of str, optional
            Columns on *pdf* holding container-level metric values, exposed
            via :attr:`container_metrics`.  These are constant per container.
        pushed : Iterable of PushedNode, optional
            Pushed-down nodes whose derived rows *pdf* carries, unpickled with the
            expressions built on this cache; :meth:`materialized` serves them by
            identity.  Presence rows (``PRESENCE_VARIANT``) give a channel whose
            pushdowns emitted no rows its metadata entry; no node reads them, so such
            a node is evaluated normally, on the channel's empty raw rows.
        """
        self._cid_col = col_map["cid"]
        self._ch_col = col_map["ch"]
        self._ts_col = col_map["ts"]
        self._te_col = col_map["te"]
        self._val_col = col_map["val"]
        self._conv_col = col_map.get("conv")
        self._has_conversion = self._conv_col is not None and self._conv_col in pdf.columns
        # String POI slices read their value from this column; series-type dispatch
        # is driven by the selector passed to load_blob, not a per-row marker.
        self._value_string_col = col_map.get("value_string")
        self._container_tag_cols = list(container_tag_cols or [])
        self._container_metric_cols = list(container_metric_cols or [])
        # By id(node); the entries keep their nodes alive, so the ids stay unique.
        self._pushed = {id(entry.node): entry for entry in pushed}
        has_variants = VARIANT_COL in pdf.columns

        # *pdf* holds channel data for a whole container, so avoid creating unnecessary copies of the data.
        meta_cols = [
            c
            for c in pdf.columns
            if c not in (self._ts_col, self._te_col, self._val_col, VARIANT_COL)
        ]
        meta_source = pdf
        if "selector_ids" in pdf.columns:
            meta_source = pdf.loc[pdf["selector_ids"].notna()]
        first_rows = ~meta_source.duplicated(subset=[self._cid_col, self._ch_col])
        self.mdf = meta_source.loc[first_rows, meta_cols].reset_index(drop=True)
        group_cols = [self._cid_col, self._ch_col] + ([VARIANT_COL] if has_variants else [])
        pdf.sort_values([*group_cols, self._ts_col], inplace=True, ignore_index=True)
        self.pdf = pdf

        # Each (cid, ch, variant) group is a contiguous block after the sort, so its
        # row positions collapse to a (start, stop) range
        self._ranges = {
            (key if has_variants else (*key, RAW_VARIANT)): (
                int(positions[0]),
                int(positions[-1]) + 1,
            )
            for key, positions in pdf.groupby(group_cols, sort=False).indices.items()
        }

    def resolve(self, selection):
        """
        Resolve a channel (time-series) selector to its candidate rows.

        Parameters
        ----------
        selection : TimeSeriesSelector
            The channel selector whose tag expression (``selection._expr``)
            identifies the matching channel(s).
        Returns
        -------
        pd.DataFrame
            DataFrame containing the resolved candidates.
        """
        if "selector_ids" in self.mdf.columns:
            idx = self.mdf["selector_ids"].apply(
                lambda arr: arr is not None and selection.selector_id in arr
            )
            return self.mdf[idx]
        idx = selection._expr.build_pandas(self.mdf)
        return self.mdf[idx]

    def load_blob(
        self,
        mid,
        cid,
        uses_alias: bool = False,
        series_type=None,
        value_type=SeriesValueType.DOUBLE,
        variant: int = RAW_VARIANT,
        converted: bool = False,
    ):
        """
        Load a time series blob from the DataFrame.

        The **calling selector** chooses the series type (via *series_type* /
        *value_type*), so no per-row discriminator column is needed: a
        ``POINTS_IN_TIME`` selector yields a :class:`PointsInTimeSeries` (string-
        valued when *value_type* is ``STRING``, else numeric), otherwise a
        :class:`SampleSeries`. The declared type is validated against the silver
        metadata in the solve prelude, so the data stays authoritative.

        When the underlying *pdf* carries a conversion-factor column (the
        column named by ``col_map["conv"]``) **and** the caller evaluates
        to a SampleSeries, the values are multiplied by that factor, unless
        the variant's values are *converted* already. Direct selectors on the same physical channel always receive raw
        values; unit conversion is a property of the alias, not of the channel.

        Parameters
        ----------
        mid : Any
            Container or measurement ID.
        cid : Any
            Channel ID.
        uses_alias : bool, optional
            ``True`` when the calling selector resolved via channel_mapping.
            Gates the per-channel conversion factor; defaults to ``False``.
        series_type : SeriesType, optional
            The calling selector's series type; ``POINTS_IN_TIME`` builds a
            :class:`PointsInTimeSeries`. ``None`` (default) builds a
            :class:`SampleSeries`.
        value_type : SeriesValueType, optional
            For a POI selector, its declared value type; ``STRING`` reads the
            string value column, otherwise the numeric one.
        variant : int, optional
            Rows to read: raw (``RAW_VARIANT``, default) or a pushdown's derived rows.
        converted : bool, optional
            Whether the variant's values are unit converted already (in Spark);
            defaults to ``False``.

        Returns
        -------
        SampleSeries or PointsInTimeSeries
        """
        s = self._slice(mid, cid, variant)

        if series_type == SeriesType.POINTS_IN_TIME:
            # The selector's declared value type picks the column; the constructor
            # reconciles values-vs-type. A channel may carry both value columns —
            # we simply read the declared one.
            value_col = (
                self._value_string_col if value_type is SeriesValueType.STRING else self._val_col
            )
            if value_col is None or value_col not in s.columns:
                raise ValueError(
                    f"POI channel declared {value_type} but its value column is not available"
                )
            return PointsInTimeSeries(s[self._ts_col], s[value_col], value_type=value_type)

        return self.to_sample_series(s, uses_alias=uses_alias, converted=converted)

    def materialized(self, expression):
        """Serve a pushed-down node from its derived rows.

        Returns ``None`` (evaluate normally) unless the node object *expression* is
        pushed down and each of its selectors' channels carries derived rows in this
        container.  A channel also read by a selector that is not pushed down ships
        its raw rows only, so the node is evaluated from those.

        Parameters
        ----------
        expression : TimeSeriesExpression
            The node about to be built.

        Returns
        -------
        Any or None
            The result decoded by the codec of the rows' shape, or ``None``.
        """
        entry = self._pushed.get(id(expression))
        if entry is None:
            return None
        if entry.any_channel:
            # A sync node's rows ship on the first of its inputs' channels in the container.
            shipping = [s for s in entry.selectors if self._has_rows(s, entry.variant)]
            if not shipping:
                return None
            entry = dataclasses.replace(entry, selectors=(shipping[0],))
        elif not all(self._has_rows(s, entry.variant) for s in entry.selectors):
            return None
        return codec_for(entry.shape).decode(entry, self)

    def _has_rows(self, selector, variant: int) -> bool:
        """Whether *selector*'s channel in this container has rows of *variant*."""
        candidates = self.resolve(selector)
        if len(candidates) == 0:
            return False
        mid, cid = candidates[self._cid_col].iloc[0], candidates[self._ch_col].iloc[0]
        return (mid, cid, variant) in self._ranges

    def to_sample_series(
        self, rows: pd.DataFrame, uses_alias: bool = False, converted: bool = False
    ) -> SampleSeries:
        """Build a :class:`SampleSeries` from channel-data *rows* of one channel.

        Applies the per-channel conversion factor when *uses_alias* is ``True`` and
        the rows are not *converted* already (see :meth:`load_blob`).
        """
        values = rows[self._val_col]
        if self._has_conversion and len(rows) > 0 and uses_alias and not converted:
            factor = rows[self._conv_col].iloc[0]
            if pd.notna(factor):
                values = values * factor
        return SampleSeries(rows[self._ts_col], rows[self._te_col], values)

    @property
    def tstart_col(self) -> str:
        """Name of the ``tstart`` column of the cached rows."""
        return self._ts_col

    @property
    def tend_col(self) -> str:
        """Name of the ``tend`` column of the cached rows."""
        return self._te_col

    @property
    def value_col(self) -> str:
        """Name of the numeric value column of the cached rows."""
        return self._val_col

    def _slice(self, mid, cid, variant: int) -> pd.DataFrame:
        """Rows of one container/channel/variant (empty when absent)."""
        lo, hi = self._ranges.get((mid, cid, variant), (0, 0))
        return self.pdf.iloc[lo:hi]

    @property
    def container_tags(self) -> dict:
        """Requested container-tag values for this container (constant per container)."""
        return self._container_meta(self._container_tag_cols)

    @property
    def container_metrics(self) -> dict:
        """Requested container-metric values for this container (constant per container)."""
        return self._container_meta(self._container_metric_cols)

    def _container_meta(self, cols) -> dict:
        """Read *cols* off the first metadata row (values are container-constant)."""
        if not cols or len(self.mdf) == 0:
            return {}
        row = self.mdf.iloc[0]
        return {c: row[c] for c in cols if c in self.mdf.columns}


class DefaultSolver(QuerySolver):
    """
    The default query-engine solver.  Adapts to the shape of the silver layer.

    Channel selection works in two modes, chosen per query by whether a
    ``channel_tags_table`` is configured on the database:

    - **EAV channel_tags** (``channel_tags_table`` set): channel attributes
      such as ``channel_name`` live as narrow key/value rows in a
      ``channel_tags`` table, which is pivoted to wide format on the fly and
      matched against the channel selectors.
    - **Wide channel_metrics** (no ``channel_tags_table``): the selection
      attributes are columns on ``channel_metrics`` and are matched directly,
      with no pivot.

    Container tags are likewise optional: when a ``container_tags_table`` is
    configured the narrow/EAV table is pivoted for tag-based container
    filtering; otherwise container attributes are expected as columns on
    ``container_metrics`` (wide-only model).  The solver additionally supports
    channel-alias resolution via the ``channel_mapping`` table and per-alias
    unit conversion via the ``unit_conversion`` table.

    Physical column names that differ from the framework-internal names are
    translated via per-table ``column_name_mapping`` entries at the point
    where each table is read.  All subsequent processing uses the internal
    column names exposed by :class:`SolverConfig`.

    Parameters
    ----------
    spark : SparkSession
        Spark session used for query execution.
    config : SolverConfig or None
        Optional configuration.  When *None* (default) no filtering by
        project or toolbox is applied.
    is_raw_data : bool, optional
        Whether the input data is raw point data (timestamp column)
        rather than RLE format (tstart/tend columns).
    drop_implausible_data : bool, optional
        Whether to drop data points marked as implausible before
        processing.  Requires an ``is_plausible`` column in the
        silver layer.
    raw_encoder : RawEncoder, optional
        Which encoder converts RAW point data into intervals for solving.
        ``RawEncoder.RLE`` (default) run-length encodes equal-valued runs;
        ``RawEncoder.INTERVAL`` only derives ``tend`` and drops exact
        duplicates.  Only consulted when ``is_raw_data`` is ``True``.
    enable_pushdown : bool, optional
        Whether to compute supported expression subtrees (e.g.
        ``channel.resample(rate)``) natively in Spark before the pandas UDF, so
        fewer rows are shipped to it (see :class:`QueryOptimizer`).  A channel
        is only pushed down when every use of it in the solve is.  Default
        ``False``.
    pushdown_chunk_rows : int, optional
        Average number of rows per chunk of a pushed-down channel (a sample
        counts once per pushed-down expression reading it).  A chunk is processed
        as one group: larger chunks need more memory per group.  Must be
        ``>= 1``; only used with ``enable_pushdown``.  Default ``500000``.
    """

    def __init__(
        self,
        spark,
        config: SolverConfig | None = None,
        is_raw_data: bool = False,
        drop_implausible_data: bool = False,
        raw_encoder: RawEncoder = RawEncoder.RLE,
        enable_pushdown: bool = False,
        pushdown_chunk_rows: int = CHUNK_ROWS,
        sync_chunk_rows: int | None = None,
        enable_sync_pushdown: bool = True,
    ):
        if pushdown_chunk_rows < 1:
            raise ValueError(f"pushdown_chunk_rows must be >= 1, got {pushdown_chunk_rows}")
        super().__init__(config=config)
        self.spark = spark
        self.is_raw_data = is_raw_data
        self.drop_implausible_data: bool = drop_implausible_data
        self.raw_encoder: RawEncoder = raw_encoder
        rules = (
            None if enable_sync_pushdown else [rule for rule in default_rules() if not rule.sync]
        )
        self.optimizer: QueryOptimizer | None = QueryOptimizer(rules) if enable_pushdown else None
        self.pushdown_chunk_rows: int = pushdown_chunk_rows
        self.sync_chunk_rows: int | None = sync_chunk_rows
        # In RAW mode an is_plausible channels filter drops samples before raw
        # encoding, bridging intervals instead of splitting them. Reject it.
        self.config.reject_implausible_channels_filter_in_raw(is_raw=self.is_raw_data)
        self.channel_encoder: RleEncoder | IntervalEncoder = self._build_channel_encoder()

    def _build_channel_encoder(self) -> RleEncoder | IntervalEncoder:
        """Construct the raw -> interval encoder selected by ``raw_encoder``.

        Both encoders expose ``prepare_channels_df`` and honor
        ``drop_implausible_data``; they differ only in whether equal-valued
        consecutive samples are collapsed into a single run (RLE) or kept as
        separate intervals (INTERVAL).
        """
        if self.raw_encoder is RawEncoder.INTERVAL:
            return IntervalEncoder(
                config=self.config,
                drop_implausible_data_points=self.drop_implausible_data,
            )
        return RleEncoder(
            config=self.config,
            drop_implausible_data_points=self.drop_implausible_data,
        )

    # ------------------------------------------------------------------
    # Solver stages
    # ------------------------------------------------------------------

    def _scoped_container_tags(self, query) -> DataFrame:
        """Read the EAV ``container_tags`` table scoped to the solver config.

        Applies the per-table ``column_name_mapping``, the top-level
        ``project_id`` filter, and the per-table ``container_tags.filters``.

        Parameters
        ----------
        query : QueryBuilder
            Query object (database + config).

        Returns
        -------
        pyspark.sql.DataFrame
            The scoped, column-mapped ``container_tags`` (EAV) frame.
        """
        tags = query.db.container_tags(self.spark)
        tags = self._apply_column_mapping(tags, self.config.container_tags.column_name_mapping)
        if self.config.project_id is not None:
            tags = tags.where(F.col(self.config.project_id_col) == self.config.project_id)
        for col_name, value in self.config.container_tags.filters.items():
            tags = tags.where(F.col(col_name) == value)
        return tags

    def _pivot_container_tags(self, tags_df, keys) -> DataFrame:
        """Pivot scoped ``container_tags`` rows to one column per key in *keys*.

        Parameters
        ----------
        tags_df : pyspark.sql.DataFrame
            Scoped EAV frame from :meth:`_scoped_container_tags`.
        keys : Iterable[str]
            Tag keys to pivot into columns.

        Returns
        -------
        pyspark.sql.DataFrame
            ``container_id`` plus one column per requested key (first value per
            ``(container_id, key)``).
        """
        tag_key_col = self.config.tag_key_col
        return (
            tags_df.where(F.col(tag_key_col).isin(list(keys)))
            .groupBy(self.config.container_id_col)
            .pivot(tag_key_col, list(keys))
            .agg(F.first(self.config.tag_value_col))
        )

    def filter_container_tags(self, spark, query) -> DataFrame:
        """
        Filter container tags from the key-value-store table (narrow/EAV format).

        If no ``container_tags_table`` is configured on the database, this
        stage is a no-op and an empty DataFrame is returned: the solver is
        operating on a wide-only data model (no narrow container_tags table).

        Otherwise, reads the narrow-format key-value-store table, applies the
        per-table ``column_name_mapping`` to rename physical columns to
        internal names, then applies the top-level ``project_id`` filter
        and any per-table ``container_tags.filters``.  Pivots to wide format
        if tag filters are present.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        query : QueryBuilder
            The query object containing filters and db info.

        Returns
        -------
        DataFrame
            A DataFrame containing the filtered container_ids.
            If no ``container_tags_table`` is configured, an empty DataFrame.
            If no tag filters are present, returns distinct container_ids.
            Otherwise, returns pivoted data with filter expressions applied.
        """
        if query.db.config.container_tags_table is None:
            return spark.createDataFrame([], schema=T.StructType([]))

        container_id_col = self.config.container_id_col

        filters = []
        required_elements = []
        for filt in query.filters:
            if isinstance(filt, TagExpression):
                filters.append(filt)
                required_elements.extend(filt.required_tags())
        required_elements = set(required_elements)

        tags = self._scoped_container_tags(query)

        if len(filters) == 0:
            return tags.select(container_id_col).distinct()

        tags = self._pivot_container_tags(tags, required_elements)
        tags = tags.where(self._build_expr(filters))
        return tags.select(container_id_col).distinct()

    def filter_container_metrics(
        self, spark, query, container_df, pre_filtered_containers_df=None
    ) -> DataFrame:
        """
        Filter container_metrics and join with tag-filtered container IDs.

        Reads the ``container_metrics`` table, applies the per-table
        ``column_name_mapping`` to rename physical columns to internal names,
        applies the top-level ``project_id`` filter, any per-table
        ``container_metrics.filters``, and any ``MetricExpression`` filters
        extracted from the query.  Finally, inner-joins the result with the
        tag-filtered container DataFrame.

        If no ``container_tags_table`` is configured on the database, the
        join with ``container_df`` is skipped: stage 1 produced no
        container IDs because no narrow tag table exists.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        query : QueryBuilder
            Query object containing filters and db info.
        container_df : pyspark.sql.DataFrame
            DataFrame containing tag-filtered container IDs (output of
            :meth:`filter_container_tags`).
        pre_filtered_containers_df : pyspark.sql.DataFrame, optional
            Pre-filtered container_metrics DataFrame.  When provided, it
            replaces the read from ``query.db.container_metrics``.

        Returns
        -------
        pyspark.sql.DataFrame
            Filtered container metrics with all original columns preserved.
            Deduplicated by ``container_id``.
        """
        container_id_col = self.config.container_id_col

        metric_filters = [filt for filt in query.filters if isinstance(filt, MetricExpression)]

        metrics = self.scoped_container_metrics(self.spark, query, pre_filtered_containers_df)

        if len(metric_filters) > 0:
            metrics = metrics.where(self._build_expr(metric_filters))

        if query.db.config.container_tags_table is None:
            return metrics.dropDuplicates([container_id_col])

        return metrics.join(
            F.broadcast(container_df.select(container_id_col)),
            on=container_id_col,
            how="inner",
        ).dropDuplicates([container_id_col])

    def filter_channel_tags(self, spark, db, container_df, selectors) -> DataFrame:
        """
        Stage 3: resolve channel selectors against the EAV ``channel_tags``
        table, or pass through when no such table is configured.

        When a ``channel_tags_table`` is configured on the database, the narrow
        key/value rows are pivoted to wide format (one column per required tag
        key), matched against the selectors, and each surviving
        ``(container_id, channel_id)`` row is assigned the ids of every selector
        it matches (``selector_ids``).  Stage 4 drops channels lacking metric
        entries and resolves each selector to one channel per container.

        When no ``channel_tags_table`` is configured, the channel-selection
        attributes (e.g. ``channel_name``) live as columns on
        ``channel_metrics``; this stage is then a pass-through and the matching
        happens in :meth:`filter_channel_metrics`.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        db : MeasurementDB
            Measurement database for table access.
        container_df : pyspark.sql.DataFrame
            DataFrame containing the tag-filtered container information.
        selectors : list[TimeSeriesSelector]
            Non-aliased (direct) selectors.

        Returns
        -------
        pyspark.sql.DataFrame
            ``(container_id, channel_id, selector_ids)`` in EAV mode, or the
            input container DataFrame unchanged in wide mode.
        """
        if db.config.channel_tags_table is None:
            return container_df

        container_id_col = self.config.container_id_col
        channel_id_col = self.config.channel_id_col
        tag_key_col = self.config.tag_key_col
        tag_value_col = self.config.tag_value_col

        if len(selectors) == 0:
            return self._empty_channel_match_df(spark, db)

        mids = container_df.select(container_id_col).distinct()

        required_tags = set()
        for selector in selectors:
            required_tags.update(selector.required_tags())

        tbl = db.channel_tags(spark)
        tbl = self._apply_column_mapping(tbl, self.config.channel_tags.column_name_mapping)
        expr = self._build_expr(selectors)

        tags = (
            tbl.where(F.col(tag_key_col).isin(required_tags))
            .join(F.broadcast(mids), on=[container_id_col], how="inner")
            .groupBy(container_id_col, channel_id_col)
            .pivot(tag_key_col, list(required_tags))
            .agg(F.first(F.col(tag_value_col)))
            .where(expr)
        )
        tags = tags.withColumn("selector_ids", self._build_selector_ids_expr(selectors))
        return tags.select(container_id_col, channel_id_col, "selector_ids")

    def filter_channel_metrics(self, spark, db, channel_df, selectors) -> DataFrame:
        """
        Stage 4: produce ``(container_id, channel_id, selector_ids)``.

        In EAV mode (``channel_tags_table`` configured) *channel_df* already
        carries the matching ``selector_ids`` from :meth:`filter_channel_tags`;
        this stage inner-joins ``channel_metrics`` on ``(container_id,
        channel_id)`` to drop channels without metric entries.

        In wide mode (no ``channel_tags_table``) *channel_df* is the container
        frame; the selectors are applied directly to ``channel_metrics``
        columns, the result is restricted to the candidate containers, and
        ``selector_ids`` is computed from the matching selectors.

        In both modes every selector resolves independently to at most one
        channel per container: when several channels of a container match, the
        lowest ``channel_id`` is kept (string ids compare as text).  Rows with a
        null ``channel_id`` are ignored.  A channel's ``selector_ids`` lists every
        selector resolved to it.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        db : MeasurementDB
            Measurement database for table access.
        channel_df : pyspark.sql.DataFrame
            In EAV mode, the ``(container_id, channel_id, selector_ids)`` frame
            from :meth:`filter_channel_tags`; in wide mode, the container frame.
        selectors : list[TimeSeriesSelector]
            Non-aliased (direct) selectors.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame with ``(container_id, channel_id, selector_ids)``, one
            row per channel.
        """
        container_id_col = self.config.container_id_col
        channel_id_col = self.config.channel_id_col

        if len(selectors) == 0:
            return self._empty_channel_match_df(spark, db)

        channel_metrics_df = db.channel_metrics(spark)
        channel_metrics_df = self._apply_column_mapping(
            channel_metrics_df, self.config.channel_metrics.column_name_mapping
        )

        if db.config.channel_tags_table is not None:
            # EAV mode: channel_df = (container_id, channel_id, selector_ids).
            # Inner-join channel_metrics to drop channels without metric entries.
            matches = channel_metrics_df.select(container_id_col, channel_id_col).join(
                F.broadcast(channel_df),
                on=[container_id_col, channel_id_col],
                how="inner",
            )
        else:
            # Wide mode: selectors apply directly to channel_metrics columns.
            matches = (
                channel_metrics_df.where(self._build_expr(selectors))
                .join(
                    F.broadcast(channel_df.select(container_id_col)),
                    on=[container_id_col],
                    how="inner",
                )
                .withColumn("selector_ids", self._build_selector_ids_expr(selectors))
            )

        selector_id = "_selector_id"
        per_selector = (
            matches.where(F.col(channel_id_col).isNotNull())
            .select(container_id_col, channel_id_col, F.explode("selector_ids").alias(selector_id))
            .groupBy(container_id_col, selector_id)
            .agg(F.min(channel_id_col).alias(channel_id_col))
        )
        return per_selector.groupBy(container_id_col, channel_id_col).agg(
            F.collect_list(selector_id).alias("selector_ids")
        )

    def filter_aliased_channel_metrics(
        self, spark, db: MeasurementDB, container_df, selectors
    ) -> DataFrame:
        """
        Resolve aliased channel selections via the channel_mapping table.

        Applies the per-table ``column_name_mapping`` to rename physical
        columns, then applies the top-level ``project_id`` filter and any
        per-table ``channel_mapping.filters``, and finally joins with
        channel_metrics to resolve aliases.

        Every aliased selector resolves independently to at most one channel
        per container: the best ``alias_priority``, then the lowest
        ``channel_id`` (string ids compare as text), then the alias name.
        Channels with a null ``channel_id`` are ignored.

        When the database is configured with a ``unit_conversion_table`` and
        the ``channel_mapping`` table carries ``source_unit`` / ``target_unit``
        columns, this method also propagates the effective unit pair on each
        resolved row.  The effective ``source_unit`` is computed as
        ``COALESCE(channel_metrics.unit, channel_mapping.source_unit)`` so
        that the authoritative per-channel physical unit on
        ``channel_metrics`` takes precedence over the mapping-level default
        when present.  ``target_unit`` is always taken from the mapping —
        there is no analogous column on ``channel_metrics``.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        db : MeasurementDB
            Measurement database for table access.
        container_df : pyspark.sql.DataFrame
            DataFrame containing tag-filtered container IDs.
        selectors : list[TimeSeriesSelector]
            Aliased selectors extracted from the query.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame with
            ``(container_id, channel_id, <metrics-side join keys>,
            channel_alias, alias_priority, selector_ids)``, one row per
            resolved alias, where ``selector_ids`` lists the selectors resolved
            to it.  The metrics-side join key
            columns come from ``effective_alias_join_keys`` (default:
            ``channel_name``, ``data_key``) and are deduplicated in case the
            same physical column appears on both sides of a join-key tuple.
            When unit conversion is active (see above), also carries
            ``source_unit`` and ``target_unit`` columns.
        """
        container_id_col = self.config.container_id_col
        channel_id_col = self.config.channel_id_col

        if len(selectors) == 0:
            return self._empty_channel_match_df(spark, db)

        channel_mapping = db.channel_mapping(spark)
        channel_mapping = self._apply_column_mapping(
            channel_mapping, self.config.channel_mapping.column_name_mapping
        )

        if self.config.project_id is not None:
            channel_mapping = channel_mapping.where(
                F.col(self.config.project_id_col) == self.config.project_id
            )

        for col_name, value in self.config.channel_mapping.filters.items():
            channel_mapping = channel_mapping.where(F.col(col_name) == value)

        resolved_mapping = channel_mapping.where(self._build_expr(selectors))

        channel_metrics = db.channel_metrics(spark)
        channel_metrics = self._apply_column_mapping(
            channel_metrics, self.config.channel_metrics.column_name_mapping
        ).where(F.col(channel_id_col).isNotNull())
        channel_metrics = channel_metrics.join(
            F.broadcast(container_df.select(container_id_col)),
            on=[container_id_col],
            how="inner",
        )
        alias_priority_col = self.config.alias_priority_col
        channel_alias_col = self.config.channel_alias_col
        join_keys = self.config.effective_alias_join_keys

        source_unit_col = self.config.source_unit_col
        target_unit_col = self.config.target_unit_col
        unit_col = self.config.unit_col
        has_unit_cols = (
            db.config.unit_conversion_table is not None
            and source_unit_col in resolved_mapping.columns
            and target_unit_col in resolved_mapping.columns
        )
        metrics_has_unit = unit_col in channel_metrics.columns

        # Mapping-side projection: one aliased copy per mapping_col plus the
        # alias / priority columns (and the optional unit columns, aliased
        # with the ``_map_`` prefix so we can coalesce the source unit with
        # ``channel_metrics.unit`` after the join).
        mapping_select_cols = [
            F.col(mapping_col).alias(f"_map_{mapping_col}") for mapping_col, _ in join_keys
        ]
        mapping_select_cols.extend([F.col(channel_alias_col), F.col(alias_priority_col)])
        if has_unit_cols:
            mapping_select_cols.extend(
                [
                    F.col(source_unit_col).alias("_map_source_unit"),
                    F.col(target_unit_col).alias("_map_target_unit"),
                ]
            )

        resolved = channel_metrics.join(
            resolved_mapping.select(*mapping_select_cols),
            on=[
                channel_metrics[metrics_col] == F.col(f"_map_{mapping_col}")
                for mapping_col, metrics_col in join_keys
            ],
            how="inner",
        )

        # Materialize the effective source_unit / target_unit. The source unit
        # comes from ``channel_metrics.unit`` when present (authoritative
        # physical unit of the channel) and falls back to the mapping
        # ``source_unit`` otherwise.  The target unit is always taken from
        # the mapping — there is no per-channel "target" on
        # ``channel_metrics``; the target is a user choice on the alias.
        if has_unit_cols:
            if metrics_has_unit:
                resolved = resolved.withColumn(
                    source_unit_col,
                    F.coalesce(channel_metrics[unit_col], F.col("_map_source_unit")),
                )
            else:
                resolved = resolved.withColumn(source_unit_col, F.col("_map_source_unit"))
            resolved = resolved.withColumn(target_unit_col, F.col("_map_target_unit"))

        resolved = resolved.withColumn("selector_ids", self._build_selector_ids_expr(selectors))
        join_key_metrics_cols = list(dict.fromkeys(metrics_col for _, metrics_col in join_keys))
        out_cols = [
            container_id_col,
            channel_id_col,
            *join_key_metrics_cols,
            channel_alias_col,
            alias_priority_col,
            "selector_ids",
        ]
        if has_unit_cols:
            out_cols.extend([source_unit_col, target_unit_col])
        return self._one_channel_per_selector(
            resolved.select(*out_cols),
            [
                F.col(alias_priority_col).asc_nulls_last(),
                F.col(channel_id_col).asc(),
                F.col(channel_alias_col).asc(),
            ],
        )

    def _one_channel_per_selector(self, matches: DataFrame, order_by: list[Column]) -> DataFrame:
        """Keep one matched row per container and selector.

        Each selector of a row's ``selector_ids`` keeps, per container, the row
        ranked first by *order_by*; the rows' other selectors are resolved
        independently.  Rows kept for several selectors are returned once.

        Parameters
        ----------
        matches : pyspark.sql.DataFrame
            Channel matches with ``container_id``, a non-null ``channel_id`` and
            a ``selector_ids`` array, plus any other columns.
        order_by : list of pyspark.sql.Column
            Ranking of a selector's candidate rows within a container; must make
            the pick deterministic.

        Returns
        -------
        pyspark.sql.DataFrame
            The kept rows of *matches*, with ``selector_ids`` holding the
            selectors that kept them.
        """
        selector_id = "_selector_id"
        row_cols = [c for c in matches.columns if c != "selector_ids"]
        rank = Window.partitionBy(self.config.container_id_col, selector_id).orderBy(*order_by)
        return (
            matches.withColumn(selector_id, F.explode("selector_ids"))
            .withColumn("_rank", F.row_number().over(rank))
            .where(F.col("_rank") == 1)
            .groupBy(*row_cols)
            .agg(F.collect_list(selector_id).alias("selector_ids"))
            .select(*matches.columns)
        )

    def resolve_channel_selections(
        self, spark, channel_metrics_df, aliased_channel_metrics_df
    ) -> DataFrame:
        """
        Union direct and aliased channel metrics, combining selector_ids.

        When the aliased side carries ``source_unit`` / ``target_unit``
        columns (added by :meth:`filter_aliased_channel_metrics` when a
        unit conversion table is configured), those columns are preserved
        through the union and aggregation.  Direct selectors produce null
        unit columns, which causes the downstream conversion-factor join
        in :meth:`solve` to leave their values unchanged.

        Validates that each ``(container_id, channel_id)`` carries at most
        one distinct ``source_unit`` and one distinct ``target_unit``.  Per
        physical channel the unit-conversion model can attach only one
        factor; conflicting aliases would otherwise pick an arbitrary
        target and silently mis-convert one of them.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        channel_metrics_df : pyspark.sql.DataFrame
            Direct channel metrics with ``selector_ids`` array column.
        aliased_channel_metrics_df : pyspark.sql.DataFrame
            Aliased channel metrics with ``selector_ids`` array column.

        Returns
        -------
        pyspark.sql.DataFrame
            Merged DataFrame with ``(container_id, channel_id, selector_ids)``
            (plus ``source_unit`` / ``target_unit`` when present on the
            aliased side).

        Raises
        ------
        ValueError
            If two or more aliased selectors resolve to the same physical
            channel with conflicting ``source_unit`` or ``target_unit``
            values.  Up to three offending channels are listed in the
            message.
        """
        source_unit_col = self.config.source_unit_col
        target_unit_col = self.config.target_unit_col
        has_unit_cols = (
            source_unit_col in aliased_channel_metrics_df.columns
            and target_unit_col in aliased_channel_metrics_df.columns
        )

        # ``filter_aliased_channel_metrics`` emits extra columns
        # (metrics-side join keys, channel_alias, alias_priority) for the
        # channel mapping resolution dimension; the solve pipeline only
        # consumes (container_id, channel_id, selector_ids[, source_unit,
        # target_unit]) and unionByName requires matching schemas.
        aliased_solve_cols = [
            self.config.container_id_col,
            self.config.channel_id_col,
            "selector_ids",
        ]
        if has_unit_cols:
            aliased_solve_cols.extend([source_unit_col, target_unit_col])
        aliased_for_union = aliased_channel_metrics_df.select(*aliased_solve_cols)

        merged = channel_metrics_df.unionByName(
            aliased_for_union, allowMissingColumns=has_unit_cols
        )

        agg_exprs = [F.flatten(F.collect_list("selector_ids")).alias("selector_ids")]
        if has_unit_cols:
            # Distinct units: size > 1 is a conflict, else the single element is
            # the unit.  Not collect_set: Databricks may plan copies of several
            # collect_set differently, which blocks exchange reuse.
            source_units = F.array_distinct(F.collect_list(source_unit_col))
            target_units = F.array_distinct(F.collect_list(target_unit_col))
            agg_exprs.append(source_units.alias("_source_units"))
            agg_exprs.append(target_units.alias("_target_units"))

        grouped = merged.groupBy(
            self.config.container_id_col,
            self.config.channel_id_col,
        ).agg(*agg_exprs)

        if has_unit_cols:
            # TODO(unit-conversion): lift this limitation by attaching the
            # conversion factor to the selector instead of the channel row
            # (see PR #30 review).
            conflicts = (
                grouped.where((F.size("_source_units") > 1) | (F.size("_target_units") > 1))
                .select(
                    self.config.container_id_col,
                    self.config.channel_id_col,
                    "_source_units",
                    "_target_units",
                )
                .limit(3)
                .collect()
            )
            if conflicts:
                details = [
                    f"(container_id={row[self.config.container_id_col]}, "
                    f"channel_id={row[self.config.channel_id_col]}): "
                    f"source_units={sorted(row['_source_units'])}, "
                    f"target_units={sorted(row['_target_units'])}"
                    for row in conflicts
                ]
                raise ValueError(
                    "Conflicting unit conversions on the same physical channel "
                    "(first 3 shown):\n" + "\n".join(details)
                )
            # Empty sets (direct-only channels) yield null via
            # try_element_at, matching the prior F.first(ignorenulls=True)
            # behavior.  Plain element_at raises on empty arrays in Spark 4.
            grouped = (
                grouped.withColumn(source_unit_col, F.try_element_at("_source_units", F.lit(1)))
                .withColumn(target_unit_col, F.try_element_at("_target_units", F.lit(1)))
                .drop("_source_units", "_target_units")
            )

        return grouped

    # ------------------------------------------------------------------
    # Unit conversion
    # ------------------------------------------------------------------

    def _validate_unit_conversion_table(self, uc_table: DataFrame) -> None:
        """Raise ``ValueError`` if the unit_conversion table contains rows
        whose ``conversion_factor`` is null, zero, or negative.

        ``conversion_factor`` is conceptually a strictly-positive number.
        A zero on the source side silently corrupts values to all-zero;
        a zero on the target side raises a cryptic Spark
        ``ArithmeticException`` deep in the conversion path under Spark 4
        ANSI mode; a negative value flips signs; a null silently skips
        conversion (contract violation, not corruption).  Catching all
        four cases here turns each into a clear, actionable error
        naming the offending row.

        Parameters
        ----------
        uc_table : pyspark.sql.DataFrame
            The ``unit_conversion`` table **after**
            ``_apply_column_mapping`` has been applied.

        Raises
        ------
        ValueError
            If any row has ``conversion_factor IS NULL`` or
            ``conversion_factor <= 0``.  Up to three offending rows are
            listed in the message.
        """
        unit_col = self.config.unit_col
        group_id_col = self.config.group_id_col
        factor_col = self.config.conversion_factor_col

        bad_rows = (
            uc_table.where(F.col(factor_col).isNull() | (F.col(factor_col) <= 0))
            .select(group_id_col, unit_col, factor_col)
            .limit(3)
            .collect()
        )
        if bad_rows:
            details = [
                f"(group_id={row[group_id_col]}, unit={row[unit_col]}, "
                f"conversion_factor={row[factor_col]})"
                for row in bad_rows
            ]
            raise ValueError(
                "Invalid conversion_factor in unit_conversion table "
                "(must be a positive non-null number; first 3 shown):\n" + "\n".join(details)
            )

    def _compute_conversion_factors(self, spark, query, channels_df: DataFrame) -> DataFrame:
        """
        Join *channels_df* with the unit conversion table to compute a
        per-channel combined conversion factor.

        The unit conversion table associates each unit with a base-unit
        scaling factor inside a unit family (``group_id``).  For a row with
        ``source_unit = S``, ``target_unit = T`` belonging to family ``G``:

        - ``_src_factor`` converts a value in ``S`` to the base unit of ``G``.
        - ``_tgt_factor`` converts a value in ``T`` to the base unit of ``G``.
        - The combined factor that converts ``S`` to ``T`` is
          ``_src_factor / _tgt_factor``.

        Rows whose source or target unit is missing on the table — or whose
        source/target units belong to different families — receive a null
        factor.  Null factors are treated as "no conversion" by the cache.

        Parameters
        ----------
        spark : SparkSession
            Active Spark session.
        query : QueryBuilder
            Query object carrying the configured ``db``.
        channels_df : pyspark.sql.DataFrame
            DataFrame that already carries ``source_unit`` / ``target_unit``
            columns (added by :meth:`filter_aliased_channel_metrics`).

        Returns
        -------
        pyspark.sql.DataFrame
            *channels_df* augmented with a ``conversion_factor`` column.

        Raises
        ------
        ValueError
            If the ``unit_conversion`` table contains a row with a null,
            zero, or negative ``conversion_factor``.  See
            :meth:`_validate_unit_conversion_table` for the underlying
            check.
        """
        uc_table = query.db.unit_conversion(spark)
        uc_table = self._apply_column_mapping(
            uc_table, self.config.unit_conversion.column_name_mapping
        )
        self._validate_unit_conversion_table(uc_table)

        unit_col = self.config.unit_col
        group_id_col = self.config.group_id_col
        factor_col = self.config.conversion_factor_col
        source_unit_col = self.config.source_unit_col
        target_unit_col = self.config.target_unit_col

        # Source-side join: fetch _src_factor and _src_group_id.
        channels_df = channels_df.join(
            F.broadcast(
                uc_table.select(
                    F.col(unit_col).alias("_src_unit"),
                    F.col(factor_col).alias("_src_factor"),
                    F.col(group_id_col).alias("_src_group_id"),
                )
            ),
            on=[channels_df[source_unit_col] == F.col("_src_unit")],
            how="left",
        ).drop("_src_unit")

        # Target-side join: must belong to the same unit family.
        channels_df = channels_df.join(
            F.broadcast(
                uc_table.select(
                    F.col(unit_col).alias("_tgt_unit"),
                    F.col(factor_col).alias("_tgt_factor"),
                    F.col(group_id_col).alias("_tgt_group_id"),
                )
            ),
            on=[
                channels_df[target_unit_col] == F.col("_tgt_unit"),
                F.col("_src_group_id") == F.col("_tgt_group_id"),
            ],
            how="left",
        ).drop("_tgt_unit", "_tgt_group_id")

        channels_df = channels_df.withColumn(
            factor_col,
            F.col("_src_factor") / F.col("_tgt_factor"),
        ).drop("_src_factor", "_src_group_id", "_tgt_factor")

        return channels_df

    # ------------------------------------------------------------------
    # Solve
    # ------------------------------------------------------------------

    @staticmethod
    def _solve_udf(
        pdf,
        selections: Iterable,
        col_map: dict[str, str],
        container_tag_cols=None,
        container_metric_cols=None,
        pushed: Iterable[PushedNode] = (),
    ) -> pd.DataFrame:
        """
        UDF to solve for a single container by applying selections.

        Parameters
        ----------
        pdf : pd.DataFrame
        selections : Iterable
            List of selection expressions to apply.
        col_map : dict[str, str]
            Column name mapping for the cache.
        container_tag_cols : list of str, optional
            Columns on *pdf* holding container-level tag values, exposed to
            expressions via ``cache.container_tags``.
        container_metric_cols : list of str, optional
            Columns on *pdf* holding container-level metric values, exposed to
            expressions via ``cache.container_metrics``.
        pushed : Iterable of PushedNode, optional
            The pushed-down nodes of *selections* whose derived rows *pdf* carries.

        Returns
        -------
        pd.DataFrame
            DataFrame containing results for each selection.
        """
        cid_col = col_map["cid"]
        result = {cid_col: [pdf[cid_col].iloc[0]]}
        cache = TimeSeriesCache(
            pdf,
            col_map=col_map,
            container_tag_cols=container_tag_cols,
            container_metric_cols=container_metric_cols,
            pushed=pushed,
        )
        for s in selections:
            res = s.build(cache)
            if hasattr(res, "serialize") and callable(res.serialize):
                res = res.serialize()
            elif hasattr(res, "get_data") and callable(res.get_data):
                res = res.get_data()
            result[s._alias] = [res]
        return pd.DataFrame(result)

    def solve(self, query, channels_df, selections, dtypes) -> DataFrame:
        """
        Solve the query by grouping channels and applying selections.

        When a ``unit_conversion_table`` is configured on the database and
        *channels_df* carries ``source_unit`` / ``target_unit`` columns
        (added upstream by :meth:`filter_aliased_channel_metrics`),
        per-channel conversion factors are computed and propagated into
        the grouped-map UDF so that time-series values are converted from
        the source to the target unit on the fly.

        Parameters
        ----------
        query : QueryBuilder
            Query object containing database and filter information.
        channels_df : pyspark.sql.DataFrame
            DataFrame containing channel information.
        selections : list
            List of selection expressions to apply.
        dtypes : list
            List of data types for each selection.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame containing results for each container.

        Notes
        -----
        When every selection is a pushdown as a whole whose shape has a native value
        (see :meth:`PushdownPlan.native_selections`), e.g. ``(rpm > 5000)``, the
        result is computed in Spark from the derived rows and no pandas UDF runs.
        """
        col_map = self.config.col_map
        q, joined_df, container_count, plan, native = self._prepare_channels_join(
            query, channels_df, solve_selections=selections
        )
        schema = self._build_solve_output_schema(q, selections, dtypes)
        if native is not None:
            # A plan, so container_count > 0.
            logger.info("Selections solved natively in Spark, without the pandas UDF")
            rows = joined_df.repartition(container_count, self.config.container_id_col)
            # Merges the pieces of finishing rules (e.g. condition intervals) per series;
            # windows within a container, so it adds a sort but no shuffle.
            rows = finish_rows(rows, plan, self.config)
            return native_solve_rows(rows, schema, native, selections, self.config)

        container_tag_cols, container_metric_cols = self._container_meta_cols(query)
        solve_udf = F.pandas_udf(
            partial(
                DefaultSolver._solve_udf,
                selections=selections,
                col_map=col_map,
                container_tag_cols=container_tag_cols,
                container_metric_cols=container_metric_cols,
                pushed=plan.pushed_nodes if plan is not None else (),
            ),
            schema,
            F.PandasUDFType.GROUPED_MAP,
        )
        return self._apply_grouped_map(
            joined_df,
            container_count,
            schema,
            solve_udf,
            container_meta_cols=[*container_tag_cols, *container_metric_cols],
            plan=plan,
        )

    def _prepare_channels_join(
        self, query, channels_df, calculated_channels=None, solve_selections=None
    ) -> tuple[DataFrame, DataFrame, int, PushdownPlan | None, Any]:
        """Shared prelude for :meth:`solve` and :meth:`solve_calculated_channels`.

        Applies optional per-channel unit conversion, reads and column-maps the
        channel-data table (raw-encoding it when in raw mode), applies the
        per-table ``channels.filters`` as equality predicates (after
        ``column_name_mapping``), broadcast-joins it to the channel-match frame
        on ``[container_id, channel_id]``, and counts the distinct containers.
        Any container-metadata columns already on
        *channels_df* (attached by :meth:`attach_container_metadata`) ride
        through the broadcast join into ``joined_df``.

        With pushdown enabled, subtrees chosen by the optimizer are computed on
        the channel data before the join (see :meth:`_apply_pushdowns`), and
        ``joined_df`` carries their derived rows instead of the raw rows they
        replace.

        Parameters
        ----------
        query : QueryBuilder
            Query object containing database and filter information.
        channels_df : pyspark.sql.DataFrame
            Channel-match DataFrame from the filter pipeline.
        calculated_channels : list, optional
            The ``CalculatedChannel`` selections of :meth:`solve_calculated_channels`,
            solved without the UDF if :meth:`PushdownPlan.native_targets` allows it.
        solve_selections : list, optional
            The selections of :meth:`solve`, solved without the UDF if
            :meth:`PushdownPlan.native_selections` allows it.

        Returns
        -------
        tuple[DataFrame, DataFrame, int, PushdownPlan or None, Any]
            ``(channels_q, joined_df, container_count, plan, native)`` —
            the column-mapped channel-data DataFrame (authoritative for output
            ``container_id`` / ``channel_id`` types), the join fed to the
            grouped-map UDF, the number of distinct containers, the pushdown
            plan the UDF must receive (``None`` when nothing is pushed down),
            and the result of ``native_targets`` / ``native_selections`` for the
            given selections (``None`` unless they are solved natively;
            ``joined_df`` then holds no raw rows).
        """
        source_unit_col = self.config.source_unit_col
        target_unit_col = self.config.target_unit_col

        has_conversion_table = getattr(query.db.config, "unit_conversion_table", None) is not None
        has_unit_cols = (
            source_unit_col in channels_df.columns and target_unit_col in channels_df.columns
        )

        if has_conversion_table and has_unit_cols:
            channels_df = self._compute_conversion_factors(self.spark, query, channels_df)

        for col_name in (source_unit_col, target_unit_col):
            if col_name in channels_df.columns:
                channels_df = channels_df.drop(col_name)

        q = query.db.channels(self.spark)
        q = self._apply_column_mapping(q, self.config.channels.column_name_mapping)

        # Equality filters on internal column names, applied before the select
        # below so a filter may reference any channels column, dropped or not.
        for col_name, value in self.config.channels.filters.items():
            q = q.where(F.col(col_name) == value)

        if self.is_raw_data:
            # Encode the raw samples into intervals (RLE or interval) for the solving step.
            q = self.channel_encoder.prepare_channels_df(q)

        # Ship only the columns the UDF consumes; any extra physical columns
        # on the channels table would otherwise cross Arrow into every group's
        # pandas frame.
        q = q.select(
            self.config.container_id_col,
            self.config.channel_id_col,
            self.config.tstart_col,
            self.config.tend_col,
            self.config.value_col,
        )

        # POI channel data is unioned in AFTER RLE encoding above, so its
        # zero-duration points are never run-length merged.
        if DefaultSolver._query_contains_poi_selections(query.selections):
            q = self._union_poi_channel_data(query, q)

        container_count = channels_df.select(self.config.container_id_col).distinct().count()
        native = _native_result(calculated_channels, solve_selections)
        plan = None
        if container_count > 0:
            plan = self._plan_pushdowns(query, q, lambda p: native(p) is not None)
        channel_data = q
        targets = None
        if plan is not None:
            targets = native(plan)
            # Raw rows are only read by the UDF, for selectors that are not pushed down.
            include_raw = targets is None and bool(plan.raw_selector_ids)
            channel_data = self._apply_pushdowns(q, channels_df, plan, include_raw)

        joined_df = channel_data.join(
            F.broadcast(channels_df),
            on=[self.config.container_id_col, self.config.channel_id_col],
        )
        return q, joined_df, container_count, plan, targets

    def _plan_pushdowns(self, query, channels_q: DataFrame, native=None) -> PushdownPlan | None:
        """Plan the pushdowns for *query*, or ``None`` when disabled or nothing applies.

        *native* tells whether a plan solves the call without the pandas UDF
        (:meth:`QueryOptimizer.optimize`).
        """
        if self.optimizer is None:
            return None
        plan = self.optimizer.optimize(
            query.selections,
            PushdownContext.from_schema(channels_q.schema, self.config),
            native=native,
        )
        if plan.is_empty:
            return None
        logger.info("Spark pushdown plan: %s", plan.describe())
        return plan

    def _apply_pushdowns(
        self,
        channels_q: DataFrame,
        channels_df: DataFrame,
        plan: PushdownPlan,
        include_raw: bool,
    ) -> DataFrame:
        """Replace raw channel data with the derived rows of *plan* where possible.

        Each matched channel ships the variants of
        :meth:`PushdownPlan.channel_variants`: its raw data (variant ``0``)
        while any of its selectors still needs it, otherwise the derived
        variants of its selectors, computed by their rules (see
        :func:`~impulse_query_engine.analyze.query.optimizer.apply_pushdowns`).
        The result carries a :data:`VARIANT_COL` column and keeps the
        channel-data columns and types, except a numeric value column, which ships as
        double; raw rows are kept only if *include_raw*.
        """
        key = [self.config.container_id_col, self.config.channel_id_col]
        conv = self.config.conversion_factor_col
        # Rules computing on converted values read the channel's factor in Spark.
        factor = [F.col(conv).alias(FACTOR_COL)] if conv in channels_df.columns else []
        feeds = []
        if not plan.sync_layout.is_empty:
            ids = PushdownPlan.channel_selector_ids(F.col("selector_ids"))
            feeds = [plan.sync_layout.channel_feeds(ids).alias(FEEDS_COL)]
        variants = channels_df.select(
            *key,
            plan.channel_variants(F.col("selector_ids")).alias(VARIANTS_COL),
            *factor,
            *feeds,
        )
        return apply_pushdowns(
            channels_q,
            variants,
            plan,
            self.config,
            include_raw=include_raw,
            chunk_rows=self.pushdown_chunk_rows,
            sync_chunk_rows=self.sync_chunk_rows,
        )

    @staticmethod
    def _query_contains_poi_selections(selections: Iterable[Any]) -> bool:
        """True when any *leaf* selector resolved by the query is a POINTS_IN_TIME channel.

        Walks the full expression tree via ``collect_selectors``,
        used to skip the POI-table union if no POI channels are present.
        """
        return any(
            selector.series_type is SeriesType.POINTS_IN_TIME
            for selector in TimeSeriesExpression.collect_selectors(selections)
        )

    def _union_poi_channel_data(self, query, channels_q: DataFrame) -> DataFrame:
        """Union POI channel-data rows into the (already-encoded) channel-data frame.

        Reads ``poi_channels``, column-maps it, and projects it into the
        channel-data superset — POI ``timestamp`` becomes ``tstart`` (``tend``
        **null**, since a point has no validity interval, which is also the signal
        the cache validates a POI selector against), ``value_double`` becomes the
        numeric ``value`` column, and ``value_string`` rides alongside for a string
        POI channel. Each value column is projected only when the table actually
        carries it, so a numeric-only or string-only ``poi_channels`` table is
        supported; ``unionByName(allowMissingColumns=True)`` null-fills the rest.
        No per-row ``series_type`` / ``dtype`` marker is shipped: the selector
        drives series-type dispatch in :meth:`TimeSeriesCache.load_blob`.
        Returns *channels_q* unchanged when no ``poi_channels`` table is configured.
        """
        db = query.db
        if not (hasattr(db, "has_poi_channels") and db.has_poi_channels()):
            return channels_q

        cfg = self.config
        poi = db.poi_channels(self.spark)
        poi = self._apply_column_mapping(poi, cfg.poi_channels.column_name_mapping)

        # ensures poi and channel have the same dtype for start and end timestamp
        channels_q_t_start_dtype: T.DataType = channels_q.schema[cfg.tstart_col].dataType
        channels_q_t_end_dtype: T.DataType = channels_q.schema[cfg.tend_col].dataType

        select_items = [
            F.col(cfg.container_id_col),
            F.col(cfg.channel_id_col),
            F.col(cfg.poi_timestamp_col).cast(channels_q_t_start_dtype).alias(cfg.tstart_col),
            F.lit(None).cast(channels_q_t_end_dtype).alias(cfg.tend_col),
        ]
        if cfg.poi_value_double_col in poi.columns:
            select_items.append(F.col(cfg.poi_value_double_col).alias(cfg.value_col))
        if cfg.poi_value_string_col in poi.columns:
            select_items.append(F.col(cfg.poi_value_string_col))
        poi_proj = poi.select(*select_items)
        return channels_q.unionByName(poi_proj, allowMissingColumns=True)

    def _container_meta_cols(self, query) -> tuple[list[str], list[str]]:
        """Container-tag / container-metric column names the selections request."""
        return (
            TimeSeriesExpression.collect_container_tags(query.selections),
            TimeSeriesExpression.collect_container_metrics(query.selections),
        )

    def attach_container_metadata(
        self, query, channels_df, pre_filtered_containers_df=None
    ) -> DataFrame:
        """Left-join the container tags/metrics the selections request onto *channels_df*.

        The columns ride into each group's pandas frame via the broadcast join in
        :meth:`_prepare_channels_join`, without dropping channel rows.  When
        *pre_filtered_containers_df* is given, the metadata read is scoped to
        those containers.

        Parameters
        ----------
        query : QueryBuilder
            Query object (selections + db info).
        channels_df : pyspark.sql.DataFrame
            Channel-match frame from the filter pipeline.
        pre_filtered_containers_df : pyspark.sql.DataFrame, optional
            Incremental container subset to scope the metadata read to.

        Returns
        -------
        pyspark.sql.DataFrame
            *channels_df* with one column per requested tag/metric left-joined on
            (unchanged when nothing is requested).
        """
        tag_keys, metric_cols = self._container_meta_cols(query)
        if not (tag_keys or metric_cols):
            return channels_df
        meta_df = self._build_container_metadata_df(
            query, tag_keys, metric_cols, pre_filtered_containers_df
        )
        return channels_df.join(F.broadcast(meta_df), on=self.config.container_id_col, how="left")

    def _build_container_metadata_df(
        self, query, tag_keys, metric_cols, pre_filtered_containers_df=None
    ) -> DataFrame:
        """Build a one-row-per-container frame of the requested tags/metrics.

        Reads ``container_metrics`` (for metric columns) and, when tag keys are
        requested, the EAV ``container_tags`` table (pivoted to one column per
        key), reusing the shared scoping/pivot helpers.  The two sides are
        outer-joined on ``container_id``.  The result is broadcast-left-joined
        onto the channel-match frame in :meth:`attach_container_metadata`.

        Parameters
        ----------
        query : QueryBuilder
            Query object (database + config).
        tag_keys : list of str
            Requested container-tag keys (EAV).  Requires a ``container_tags_table``.
        metric_cols : list of str
            Requested container-metric column names (on ``container_metrics``).
        pre_filtered_containers_df : pyspark.sql.DataFrame, optional
            Incremental container subset.  When provided, both the metrics read
            and the tags pivot are scoped to these containers.

        Returns
        -------
        pyspark.sql.DataFrame
            ``container_id`` plus one column per requested tag/metric.

        Raises
        ------
        ValueError
            If a requested metric column does not exist on ``container_metrics``,
            or if container tags are requested without a ``container_tags_table``.
        """
        container_id_col = self.config.container_id_col
        meta_df = None

        if metric_cols:
            metrics = self.scoped_container_metrics(self.spark, query, pre_filtered_containers_df)
            window_bounds = {self.config.window_start_col, self.config.window_stop_col}
            if window_bounds & set(metric_cols):
                # TimeWindowExpression reads the container bounds in the channel time
                # frame, computed exactly like the TimeWindowEvent fact does. The raw
                # start_ts/stop_ts stay unchanged for any other expression (e.g. UDFs).
                metrics = with_window_bounds(metrics, self.config)
            missing = [c for c in metric_cols if c not in metrics.columns]
            if missing:
                raise ValueError(
                    f"Container metric column(s) {missing} requested by an expression are "
                    f"not present on container_metrics. Available columns: {metrics.columns}"
                )
            meta_df = metrics.select(container_id_col, *metric_cols).dropDuplicates(
                [container_id_col]
            )

        if tag_keys:
            if query.db.config.container_tags_table is None:
                raise ValueError(
                    "Container tags requested by an expression "
                    f"({tag_keys}) require a container_tags_table, but none is "
                    "configured on the database."
                )
            tags = self._scoped_container_tags(query)
            if pre_filtered_containers_df is not None:
                # Scope the EAV rows to the incremental container subset before
                # the pivot so only relevant containers are read and grouped.
                scoped_ids = (
                    self.scoped_container_metrics(self.spark, query, pre_filtered_containers_df)
                    .select(container_id_col)
                    .distinct()
                )
                tags = tags.join(F.broadcast(scoped_ids), on=container_id_col, how="inner")
            tags = self._pivot_container_tags(tags, tag_keys)
            meta_df = (
                tags if meta_df is None else meta_df.join(tags, on=container_id_col, how="outer")
            )

        return meta_df

    def _apply_grouped_map(
        self,
        joined_df,
        container_count,
        schema,
        solve_udf,
        container_meta_cols=None,
        plan: PushdownPlan | None = None,
    ) -> DataFrame:
        """Run *solve_udf* per container, or return an empty frame when none match.

        With a pushdown *plan*, its finishing pass (:func:`finish_rows`) runs first.
        """
        if container_count == 0:
            return self.spark.createDataFrame([], schema=schema)

        # selector_ids is per-channel metadata and the container tags/metrics are
        # per-container — both are identical across a channel's rows.  Keep them
        # on a single row per (container_id, channel_id) so the repeated values
        # don't inflate every group's pandas frame; the cache reads them off the
        # surviving ``selector_ids``-notna row (by notna, not by position), so the
        # order is arbitrary — row_number just requires *some* ordering.  Without a
        # finishing pass, order by a constant to avoid an unnecessary per-channel
        # sort; a finishing pass leaves the rows sorted by container, channel and
        # variant, and ordering by the variant reuses that sort.
        df = joined_df.repartition(container_count, self.config.container_id_col)
        if plan is not None:
            # Merges the pieces of finishing rules (e.g. condition intervals) per series;
            # windows within a container, so it adds a sort but no shuffle.
            df = finish_rows(df, plan, self.config)
        order = [F.col(VARIANT_COL)] if plan is not None and finish_levels(plan) else [F.lit(1)]
        w = Window.partitionBy(self.config.container_id_col, self.config.channel_id_col).orderBy(
            *order
        )
        df = df.withColumn("_rn", F.row_number().over(w))
        for col_name in ["selector_ids", *(container_meta_cols or [])]:
            if col_name in df.columns:
                df = df.withColumn(col_name, F.when(F.col("_rn") == 1, F.col(col_name)))
        df = df.drop("_rn")
        return df.groupBy(self.config.container_id_col).apply(solve_udf)

    # ------------------------------------------------------------------
    # Calculated channels (narrow output)
    # ------------------------------------------------------------------

    @staticmethod
    def _solve_calculated_channels_udf(
        pdf,
        selections: Iterable,
        col_map: dict[str, str],
        container_tag_cols=None,
        container_metric_cols=None,
        pushed: Iterable[PushedNode] = (),
    ) -> pd.DataFrame:
        """
        UDF to solve calculated channels for a single container.

        Unlike :meth:`_solve_udf` (one wide row per container), this emits many
        narrow rows: each ``CalculatedChannel`` builds to its raw
        ``(tstarts, tends, values)`` arrays that are exploded into
        ``(container_id, channel_id, tstart, tend, value)`` rows.  Each channel
        supplies its own deterministic ``channel_id``
        (:attr:`CalculatedChannel.channel_id`); the identity map is *not* emitted
        here — it is constant per ``channel_id`` and attached afterward by
        :meth:`solve_calculated_channels` to keep the UDF's Arrow payload small.

        Parameters
        ----------
        pdf : pd.DataFrame
            Rows for a single container (all input channels joined in).
        selections : Iterable
            The ``CalculatedChannel`` selections to evaluate.
        col_map : dict[str, str]
            Column-name mapping for the cache (cid/ch/ts/te/val/conv).
        container_tag_cols : list of str, optional
            Columns on *pdf* holding container-level tag values, exposed to
            expressions via ``cache.container_tags``.
        container_metric_cols : list of str, optional
            Columns on *pdf* holding container-level metric values, exposed to
            expressions via ``cache.container_metrics``.
        pushed : Iterable of PushedNode, optional
            The pushed-down nodes of *selections* whose derived rows *pdf* carries.

        Returns
        -------
        pd.DataFrame
            Narrow rows for this container; empty (but full-width) when no
            calculated channel produced any samples.
        """
        cache = TimeSeriesCache(
            pdf,
            col_map=col_map,
            container_tag_cols=container_tag_cols,
            container_metric_cols=container_metric_cols,
            pushed=pushed,
        )
        cid_col = col_map["cid"]
        ch_col = col_map["ch"]
        container_id = pdf[cid_col].iloc[0]

        columns = {"tstart": [], "tend": [], "value": []}
        channel_ids, lengths = [], []
        for cc in selections:
            tstarts, tends, values = cc.build(cache)
            if not len(tstarts) == len(tends) == len(values):
                raise ValueError(
                    f"Calculated channel {cc.identity} built arrays of different lengths: "
                    f"tstarts={len(tstarts)}, tends={len(tends)}, values={len(values)}"
                )
            columns["tstart"].append(np.asarray(tstarts))
            columns["tend"].append(np.asarray(tends))
            columns["value"].append(np.asarray(values))
            channel_ids.append(cc.channel_id)
            lengths.append(len(tstarts))
            # Otherwise the last channel's arrays outlive the clear() below.
            del tstarts, tends, values

        # Concatenate one column at a time and free its parts right away, so peak
        # memory stays close to the output size.
        for name, parts in columns.items():
            columns[name] = np.concatenate(parts) if parts else np.empty(0)
            parts.clear()
        total = sum(lengths)
        return pd.DataFrame(
            {
                # A scalar broadcast shares one object across rows for string ids.
                cid_col: pd.Series(container_id, index=pd.RangeIndex(total)),
                ch_col: np.repeat(np.asarray(channel_ids, dtype=np.int64), lengths),
                **columns,
            },
            copy=False,
        )

    def solve_calculated_channels(self, query, channels_df, selections) -> DataFrame:
        """
        Solve calculated channels by grouping channels and exploding each result.

        Structurally parallels :meth:`solve` — sharing the
        :meth:`_prepare_channels_join` prelude and :meth:`_apply_grouped_map`
        tail — but the grouped-map UDF emits narrow silver-shaped rows (many per
        container) instead of one wide row.  Output columns are
        ``[container_id, channel_id, tstart, tend, value, identity]`` where
        ``identity`` is a ``MapType(string, string)`` holding the channel's
        identity dict.

        Parameters
        ----------
        query : QueryBuilder
            Query object containing database and filter information.
        channels_df : pyspark.sql.DataFrame
            Channel-match DataFrame from the filter pipeline.
        selections : list
            List of ``CalculatedChannel`` selections to evaluate.

        Returns
        -------
        pyspark.sql.DataFrame
            Narrow DataFrame of calculated-channel samples.

        Notes
        -----
        When every selection is a pushdown as a whole (see
        :meth:`PushdownPlan.native_targets`), the rows are produced in Spark from
        the derived rows and no pandas UDF runs.
        """
        self._validate_calculated_channel_id_type(query)
        col_map = self.config.col_map
        q, joined_df, container_count, plan, targets = self._prepare_channels_join(
            query, channels_df, calculated_channels=selections
        )

        if targets is not None:
            logger.info("Calculated channels solved natively in Spark, without the pandas UDF")
            native = native_calculated_channel_rows(joined_df, q.schema, targets, self.config)
            return attach_identity(native, selections, self.config.channel_id_col)

        container_tag_cols, container_metric_cols = self._container_meta_cols(query)

        schema = self._build_calculated_channels_udf_schema(q)
        solve_udf = F.pandas_udf(
            partial(
                DefaultSolver._solve_calculated_channels_udf,
                selections=selections,
                col_map=col_map,
                container_tag_cols=container_tag_cols,
                container_metric_cols=container_metric_cols,
                pushed=plan.pushed_nodes if plan is not None else (),
            ),
            schema,
            F.PandasUDFType.GROUPED_MAP,
        )
        res = self._apply_grouped_map(
            joined_df,
            container_count,
            schema,
            solve_udf,
            container_meta_cols=[*container_tag_cols, *container_metric_cols],
            plan=plan,
        )

        return attach_identity(res, selections, self.config.channel_id_col)

    def _validate_calculated_channel_id_type(self, query) -> None:
        """Raise unless the ``channels`` table's ``channel_id`` can hold calculated-channel ids.

        :attr:`CalculatedChannel.channel_id` is a 31-bit integer, which only fits
        ``IntegerType`` and ``LongType`` columns.  Only the table schema is read, so
        the check runs no Spark job.
        """
        channels = self._apply_column_mapping(
            query.db.channels(self.spark), self.config.channels.column_name_mapping
        )
        dtype = channels.schema[self.config.channel_id_col].dataType
        if not isinstance(dtype, T.IntegerType | T.LongType):
            raise ValueError(
                "Calculated channels need an integer or long channel_id column, got "
                f"{dtype.simpleString()}."
            )


def _native_result(calculated_channels, solve_selections):
    """The call's result of a plan computed without the pandas UDF, ``None`` if it needs it."""
    if calculated_channels is not None:
        return lambda plan: plan.native_targets(calculated_channels)
    if solve_selections is not None:
        return lambda plan: plan.native_selections(solve_selections)
    return lambda _: None
