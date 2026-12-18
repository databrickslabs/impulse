from __future__ import annotations

import abc
from abc import ABC
from typing import TYPE_CHECKING

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame
from pyspark.sql.column import Column

if TYPE_CHECKING:
    from impulse_query_engine.measurement_db import MeasurementDB

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesSelector,
)

from .solver_config import SolverConfig


class QuerySolver(ABC):
    """Abstract base class for query solvers.

    Defines a 6-stage filter pipeline that all solvers must implement:
    filter_container_tags -> filter_container_metrics -> filter_channel_tags ->
    filter_channel_metrics -> filter_candidates -> solve.

    ``filter_container_metrics`` must return a DataFrame that includes **all
    columns** needed for container dimensions and event bounds (e.g.
    ``container_id``, ``start_ts``/``stop_ts`` or ``start_dt``/``stop_dt``),
    not only ``container_id``.
    """

    def __init__(self, config: SolverConfig = None):
        self.config = config or SolverConfig()

    @staticmethod
    def _apply_column_mapping(df: DataFrame, mapping: dict[str, str]) -> DataFrame:
        """Rename DataFrame columns according to a physical → internal mapping."""
        for physical, internal in mapping.items():
            if physical != internal:
                df = df.withColumnRenamed(physical, internal)
        return df

    def scoped_container_metrics(self, spark, query, pre_filtered_containers_df=None) -> DataFrame:
        """Read ``container_metrics`` scoped to the solver config.

        Source is *pre_filtered_containers_df* when provided (the incremental
        container subset), otherwise the full ``container_metrics`` table.
        Applies the per-table ``column_name_mapping``, the top-level
        ``project_id`` filter, and the per-table ``container_metrics.filters``.
        Query-level ``MetricExpression`` filters are **not** applied here —
        callers add those on top when needed.

        Parameters
        ----------
        spark : pyspark.sql.SparkSession
            Active Spark session used to read the table.
        query : QueryBuilder
            Query object (database + config).
        pre_filtered_containers_df : pyspark.sql.DataFrame, optional
            Incremental subset to read instead of the full table.

        Returns
        -------
        pyspark.sql.DataFrame
            The scoped, column-mapped ``container_metrics`` frame.
        """
        if pre_filtered_containers_df is not None:
            metrics = pre_filtered_containers_df
        else:
            metrics = query.db.container_metrics(spark)
        metrics = self._apply_column_mapping(
            metrics, self.config.container_metrics.column_name_mapping
        )
        if self.config.project_id is not None:
            metrics = metrics.where(F.col(self.config.project_id_col) == self.config.project_id)
        for col_name, value in self.config.container_metrics.filters.items():
            metrics = metrics.where(F.col(col_name) == value)
        return metrics

    def _build_expr(self, filters):
        """
        Build a combined selector expression from a list of filter expressions.

        Parameters
        ----------
        filters : list
            List of filter expressions.
            Example: [MetricOp<or_(MetricOp<and_(MetricOp<eq(MetricSelector<vehicle_key>,Seat_Leon)>]
        Returns
        -------
        pyspark.sql.Column or None
            Combined selector expression or None if no filters.
        """
        expr = None
        for filt in filters:
            if expr is None:
                expr = filt.get_selector_expr()
            else:
                expr = expr | filt.get_selector_expr()
        return expr

    def _build_solve_output_schema(self, channels: DataFrame, selections, dtypes) -> T.StructType:
        """Build the grouped-map UDF output schema for the ``solve`` stage.

        The ``container_id`` field type is derived from *channels* (the
        column-mapped channels DataFrame) so it matches the physical type of
        the source table instead of being hardcoded.  Each selection
        contributes one field, named after its ``_alias`` and typed by the
        paired entry in *dtypes*.

        Parameters
        ----------
        channels : pyspark.sql.DataFrame
            The column-mapped channels DataFrame whose ``container_id`` column
            type is authoritative for the grouped output.
        selections : Iterable
            Selection expressions; each contributes a result field.
        dtypes : Iterable
            Output Spark data types, paired positionally with *selections*.

        Returns
        -------
        pyspark.sql.types.StructType
            ``[container_id, <selection aliases…>]`` schema.
        """
        entries = [
            T.StructField(
                self.config.container_id_col,
                channels.schema[self.config.container_id_col].dataType,
            )
        ]
        for s, dtype in zip(selections, dtypes, strict=False):
            entries.append(T.StructField(s._alias, dtype))
        return T.StructType(entries)

    def _build_calculated_channels_udf_schema(self, channels: DataFrame) -> T.StructType:
        """Build the grouped-map UDF return schema for calculated channels.

        This describes what :meth:`DefaultSolver._solve_calculated_channels_udf`
        returns — the narrow silver ``channel_data`` columns
        (``container_id, channel_id, tstart, tend, value``).  The ``identity``
        map is *not* part of this schema: it is constant per ``channel_id`` and
        appended by :meth:`solve_calculated_channels` after the UDF runs, so it
        never crosses the Arrow boundary.

        The ``container_id``, ``tstart``, and ``tend`` field types are derived from
        *channels* (the column-mapped channels DataFrame) so they match the physical
        source types.  ``channel_id`` is carried as ``long`` (the integer
        :attr:`CalculatedChannel.channel_id`) and cast to the silver ``channel_id`` type
        after the UDF, like the native path does.

        Parameters
        ----------
        channels : pyspark.sql.DataFrame
            The column-mapped channels DataFrame whose ``container_id`` / ``tstart`` /
            ``tend`` column types are authoritative.

        Returns
        -------
        pyspark.sql.types.StructType
            ``[container_id, channel_id, tstart, tend, value]``.
        """
        return T.StructType(
            [
                T.StructField(
                    self.config.container_id_col,
                    channels.schema[self.config.container_id_col].dataType,
                ),
                T.StructField(self.config.channel_id_col, T.LongType()),
                T.StructField(
                    self.config.tstart_col,
                    channels.schema[self.config.tstart_col].dataType,
                ),
                T.StructField(
                    self.config.tend_col,
                    channels.schema[self.config.tend_col].dataType,
                ),
                T.StructField(self.config.value_col, T.DoubleType()),
            ]
        )

    def channel_id_type(self, spark, query) -> T.DataType:
        """Return the type of the silver ``channels.channel_id`` column after column mapping.

        Calculated channels write their ids in this type: the output ``channel_id`` column
        of :meth:`solve_calculated_channels` is cast to it, and the reporting layer stores
        its ids in it. Only the table schema is read, so no Spark job runs.

        Parameters
        ----------
        spark : SparkSession
            Spark session used to read the channels table.
        query : QueryBuilder
            Query whose measurement DB provides the channels table.

        Returns
        -------
        pyspark.sql.types.DataType
            Type of the column-mapped ``channel_id`` column.

        Raises
        ------
        ValueError
            If the column is not an integer, long or string column, the types calculated
            channels support.
        """
        channels = self._apply_column_mapping(
            query.db.channels(spark), self.config.channels.column_name_mapping
        )
        dtype = channels.schema[self.config.channel_id_col].dataType
        if not isinstance(dtype, T.IntegerType | T.LongType | T.StringType):
            raise ValueError(
                "Calculated channels support integer, long or string channel_id columns; "
                f"{dtype.simpleString()} channel_id columns are not implemented yet."
            )
        return dtype

    def _empty_channel_match_df(self, spark, db: MeasurementDB) -> DataFrame:
        """Return an empty ``(container_id, channel_id, selector_ids)`` DataFrame.

        The ``container_id`` and ``channel_id`` types are derived from the
        column-mapped ``channel_metrics`` table (the source of the real
        channel-match rows this empty frame is union'd/joined with) so the
        schemas stay compatible regardless of the physical id types.
        """
        ref = self._apply_column_mapping(
            db.channel_metrics(spark), self.config.channel_metrics.column_name_mapping
        )
        return spark.createDataFrame(
            [],
            schema=T.StructType(
                [
                    T.StructField(
                        self.config.container_id_col,
                        ref.schema[self.config.container_id_col].dataType,
                    ),
                    T.StructField(
                        self.config.channel_id_col,
                        ref.schema[self.config.channel_id_col].dataType,
                    ),
                    T.StructField("selector_ids", T.ArrayType(T.LongType())),
                ]
            ),
        )

    @staticmethod
    def _build_selector_ids_expr(selectors) -> Column:
        """Build a Spark ``Column`` with the ids of every selector a row matches.

        Parameters
        ----------
        selectors : Iterable[TimeSeriesSelector]
            Selectors whose ``get_selector_expr()`` and ``selector_id`` are used.

        Returns
        -------
        pyspark.sql.Column
            ``array<long>`` of the ``selector_id`` of each selector in *selectors*
            whose expression holds for the row, in the order of *selectors*.
        """
        ids = [
            F.when(selector.get_selector_expr(), F.lit(selector.selector_id).cast("long"))
            for selector in selectors
        ]
        return F.filter(F.array(*ids), lambda sid: sid.isNotNull())

    @abc.abstractmethod
    def filter_container_tags(self, spark, query) -> DataFrame:
        """
        Abstract method to filter containers by tags.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        query : QueryBuilder
            Query object containing filters and db info.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame filtered by container tags.

        Raises
        ------
        NotImplementedError
            If not implemented by subclass.
        """
        raise NotImplementedError("Each solver must implement the filter_container_tags method.")

    @abc.abstractmethod
    def filter_container_metrics(
        self, spark, query, container_df, pre_filtered_containers_df=None
    ) -> DataFrame:
        """
        Abstract method to filter containers by metrics.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        query : QueryBuilder
            Query object containing filters and db info.
        container_df : pyspark.sql.DataFrame
            DataFrame from filter_container_tags stage.
        pre_filtered_containers_df : pyspark.sql.DataFrame, optional
            Pre-filtered containers for incremental processing.
            When provided, restricts processing to only these containers.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame containing filtered container metrics.

        Raises
        ------
        NotImplementedError
            If not implemented by subclass.
        """
        raise NotImplementedError(
            "Each solver must implement the filter_container_metrics method."
        )

    @abc.abstractmethod
    def filter_channel_tags(self, spark, db: MeasurementDB, container_df, selectors) -> DataFrame:
        """
        Stage 3: Filter channels by measurements and tags.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        db : MeasurementDB
            Measurement database for table access.
        container_df : pyspark.sql.DataFrame
            DataFrame containing container information.
        selectors : list[TimeSeriesSelector]
            Non-aliased (direct) selectors extracted from the query.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame containing filtered channel tags.

        Raises
        ------
        NotImplementedError
            If not implemented by subclass.
        """
        raise NotImplementedError("Each solver must implement the filter_channel_tags method.")

    @abc.abstractmethod
    def filter_channel_metrics(self, spark, db: MeasurementDB, channel_df, selectors) -> DataFrame:
        """
        Stage 4: Filter channels by metrics.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        db : MeasurementDB
            Measurement database for table access.
        channel_df : pyspark.sql.DataFrame
            DataFrame containing channel information.
        selectors : list[TimeSeriesSelector]
            Non-aliased (direct) selectors extracted from the query.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame with ``(container_id, channel_id, selector_ids)``
            where ``selector_ids`` is an array column.
        Raises
        ------
        NotImplementedError
            If not implemented by subclass.
        """
        raise NotImplementedError("Each solver must implement the filter_channel_metrics method.")

    def filter_aliased_channel_metrics(
        self, spark, db: MeasurementDB, container_df, selectors
    ) -> DataFrame:
        """
        Resolve aliased channel selections via the channel_mapping table.

        Parameters
        ----------
        spark : SparkSession
            Spark session used for query execution.
        db : MeasurementDB
            Measurement database for table access.
        container_df : pyspark.sql.DataFrame
            DataFrame containing filtered container IDs.
        selectors : list[TimeSeriesSelector]
            Aliased selectors extracted from the query.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame with
            ``(container_id, channel_id, <metrics-side join keys>,
            channel_alias, alias_priority, selector_ids)`` where
            ``selector_ids`` is an array column.  Implementations that
            support unit conversion additionally include ``source_unit``
            and ``target_unit`` columns.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support aliased channel resolution"
        )

    def resolve_channel_selections(
        self, spark, channel_metrics_df, aliased_channel_metrics_df
    ) -> DataFrame:
        """
        Union direct and aliased channel metrics, combining selector_ids.

        Only called when aliased selectors are present.  The default
        implementation raises ``NotImplementedError``; solvers that support
        aliasing (e.g. ``DefaultSolver``) must override this.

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
            Merged DataFrame with ``(container_id, channel_id, selector_ids)``.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support aliased channel resolution"
        )

    def attach_container_metadata(
        self, query, channels_df, pre_filtered_containers_df=None
    ) -> DataFrame:
        """Attach requested container-level tags/metrics onto the channel-match frame.

        No-op by default; solvers that inject container metadata (e.g.
        ``DefaultSolver``) override this to left-join the columns.  When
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
            *channels_df*, unchanged by default.
        """
        return channels_df

    def filter_candidates(self, query, channel_df) -> DataFrame:
        """
        Stage 5: Select best channel candidate.

        Parameters
        ----------
        query : QueryBuilder
            Query object containing filters and db info.
        channel_df : pyspark.sql.DataFrame
            DataFrame containing channel information.

        Returns
        -------
        pyspark.sql.DataFrame
            DataFrame containing selected channel candidates.
        """
        pass

    @abc.abstractmethod
    def solve(self, query, channels_df, selections, dtypes):
        """
        Stage 6: Solve query.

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
        """
        pass

    def solve_calculated_channels(self, query, channels_df, selections) -> DataFrame:
        """
        Solve calculated channels into a narrow, silver-shaped DataFrame.

        Optional stage, parallel to :meth:`solve` but emitting many rows per
        container (the exploded ``SampleSeries`` of each ``CalculatedChannel``)
        instead of one wide row.  Solvers that support calculated channels
        (e.g. ``DefaultSolver``) override this; the base implementation raises.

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
            Narrow ``[container_id, channel_id, tstart, tend, value,
            identity]`` DataFrame (``identity`` is a ``MapType(string, string)``).
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support calculated channels"
        )
