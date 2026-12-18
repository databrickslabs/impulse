import json
import logging
import warnings
import zlib
from typing import Any
from databricks.sdk import WorkspaceClient
import pyspark.sql.types as T
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesExpression,
)
from impulse_query_engine.analyze.query.query_builder import QueryBuilder
from impulse_query_engine.analyze.query.solvers.default_solver import DefaultSolver
from impulse_query_engine.analyze.query.solvers.query_solver import QuerySolver
from impulse_query_engine.measurement_db import AbstractMeasurementDB
from impulse_reporting.aggregations.aggregation_types import AggregationType
from impulse_reporting.channels.channel_types import ChannelType
from impulse_reporting.config.config_parser import (
    ImpulseConfig,
    Solvers,
    DataType,
    build_measurement_db_config,
)
from impulse_reporting.core.page import Page
from impulse_reporting.core.report_utils import (
    build_metadata_dfs,
    cleanup_temp_tables,
    collect_solvable_expressions,
    dispatch_aggregations,
    dispatch_calculated_channel_metrics,
    dispatch_calculated_channels,
    dispatch_events,
    full_recalc_names,
    group_selectables_by_type,
    merge_changed_unchanged,
    persist_channel_metrics,
    persist_dimensions_full,
    persist_dimensions_incremental,
    persist_facts_full,
    persist_facts_incremental,
    solve_calculated_channels_batched,
    solve_expressions_batched,
    split_by_hash_change,
    validate_full_recalculation_scope,
)
from impulse_reporting.events.container_boundary_event import ContainerBoundaryEvent
from impulse_reporting.events.container_event import ContainerEvent
from impulse_reporting.events.event import Event
from impulse_reporting.events.event_types import EventType
from impulse_reporting.events.time_window_event import TimeWindowEvent
from impulse_reporting.incremental.container_detector import ContainerUpsertDetector
from impulse_reporting.incremental.definition_hash_comparator import (
    DefinitionHashComparator,
)
from impulse_reporting.meta.container_dimensions import (
    ChannelMappingResolutionDimension,
    ContainerDimension,
)
from impulse_reporting.persist.report_storage import (
    ReportEntityTransformer,
    Sink,
    SinkConfig,
    UnityCatalogSink,
    UnitySinkConfig,
    WriterFactory,
)
from impulse_reporting.util.report_entity_util import ReportEntityUtil
from impulse_query_engine.telemetry import log_telemetry, telemetry_logger

logger = logging.getLogger(__name__)

_DETERMINE_REPORT_DEPRECATION_MSG = (
    "Report.determine_report() is deprecated; use Report.run() instead "
    "(run(persist_results=False) computes without writing). "
    "determine_report() will be removed in a future release."
)
_PERSIST_RESULTS_DEPRECATION_MSG = (
    "Report.persist_results() is deprecated; use Report.run() instead, which determines and "
    "persists in one call and drains capped incremental batches. "
    "persist_results() will be removed in a future release."
)


class Report:
    """Represents a report containing pages, events, and configurations for data processing and persistence."""

    def __init__(
        self,
        name: str,
        spark: SparkSession,
        workspace_client: WorkspaceClient,
        config: dict[str, Any] | None = None,
        config_path: str | None = None,
    ):
        """
        Initialize the Report object.

        Parameters
        ----------
        name : str
            Name of the report.
        spark : SparkSession
            Spark session to be used for data processing.
        workspace_client : WorkspaceClient
            Authenticated Databricks workspace client used for telemetry attribution.
        config : Optional[dict[str, Any]], optional
            Dictionary containing configuration parameters.
        config_path : Optional[str], optional
            Path to the JSON configuration file.
        Raises
        ------
        ValueError
            If neither config nor config_path is provided.
        DatabricksError
            If the workspace is not reachable.
        """
        self.name = name
        self.report_id = self.get_id()
        self.spark = spark

        self.pages = []
        self.events = []
        self.calculated_channels = []

        self.event_dfs = {}
        self.event_metadata_dfs = {}
        self.aggregation_dfs = {}
        self.aggregation_metadata_dfs = {}
        self.calculated_channel_dfs = {}
        self.calculated_channel_metadata_dfs = {}
        self.calculated_channel_metrics_dfs = {}
        self.container_dimension_df = None
        self.channel_mapping_resolution_dimension_df = None
        self._is_incremental = None
        self._changed_channel_ids = {}
        # Silver channel_id type, read once when the first calculated channel is added.
        self._silver_channel_id_type: T.DataType | None = None

        if config:
            self.config = Report.load_config_from_dict(config)
        elif config_path:
            self.config = Report.load_config_from_file(config_path)
        else:
            raise ValueError("Either config or config_path must be provided")

        self.db = Report.create_measurement_db(self.config, workspace_client)
        self.ws = self.db.ws

        self.query: QueryBuilder = Report.create_query_builder(self.db, self.config)
        self.sink: Sink | None = (
            Report.create_sink(self.config) if self.config.unity_sink else None
        )

        self.solver = Report.create_solver(self.spark, self.config)
        log_telemetry(self.ws, "solver", self.config.query_engine.solver.name)
        log_telemetry(self.ws, "data_type", self.config.query_engine.data_type.value)

    @property
    def _has_sink(self) -> bool:
        return self.sink is not None

    def get_id(self) -> int:
        """
        Returns a unique identifier for the report.

        Returns
        -------
        int
            Unique positive 32-bit integer identifier for the report.
        """
        return zlib.crc32(self.name.encode()) & 0x7FFFFFFF  # Ensures positive 32-bit int

    def get_db(self) -> AbstractMeasurementDB:
        """
        Get the measurement database associated with this report.

        Returns
        -------
        AbstractMeasurementDB
            The measurement database instance.
        """
        return self.db

    def get_solver(self) -> QuerySolver:
        """
        Get the query solver associated with this report.

        Returns
        -------
        QuerySolver
            The query solver instance.
        """
        return self.solver

    @staticmethod
    def load_config_from_file(config_path: str) -> ImpulseConfig:
        """
        Load Impulse configuration from a JSON file.

        Parameters
        ----------
        config_path : str
            Path to the JSON configuration file.
        Returns
        -------
        UnitySinkConfig
            The loaded Unity sink configuration.
        """
        with open(config_path) as f:
            data = json.load(f)
        return ImpulseConfig.model_validate(data)

    @staticmethod
    def load_config_from_dict(config_info: dict[str, Any]) -> ImpulseConfig:
        """
        Load Impulse configuration from a dictionary.

        Parameters
        ----------
        config_info : dict of str to Any
            Dictionary containing configuration parameters.

        Returns
        -------
        ImpulseConfig
            The loaded Impulse configuration.
        """
        return ImpulseConfig.model_validate(config_info)

    @staticmethod
    def create_measurement_db(config: ImpulseConfig, ws: WorkspaceClient) -> AbstractMeasurementDB:
        """
        Create the measurement database selected by ``query_engine.measurement_db``.

        Builds the registered config class from the ``source`` tables plus
        ``query_engine.measurement_db_config``, then the registered DB class.
        Maps the optional ``container_tags`` field from the Source config
        to the ``container_tags_table`` parameter expected by
        ``MeasurementDBConfig``.

        Parameters
        ----------
        config : ImpulseConfig
            The Impulse configuration.
        ws : WorkspaceClient
            Authenticated Databricks workspace client.

        Returns
        -------
        AbstractMeasurementDB
            The measurement database instance.
        """
        source_dict = dict(config.source)
        # Map config field name to MeasurementDBConfig parameter name
        if "container_tags" in source_dict:
            source_dict["container_tags_table"] = source_dict.pop("container_tags")
        db_cls, db_config = build_measurement_db_config(source_dict, config.query_engine)
        return db_cls(db_config, ws)

    @staticmethod
    def create_query_builder(db: AbstractMeasurementDB, config: ImpulseConfig) -> QueryBuilder:
        """
        Create a query builder based on the provided configuration and set container filters.

        Validates that tag filters are only used when a
        ``container_tags_table`` is configured in ``source``.  DefaultSolver
        supports tag and metric filters, but tag filters require the narrow
        ``container_tags`` table to be available.

        Parameters
        ----------
        db : AbstractMeasurementDB
            The measurement database instance.
        config : ImpulseConfig
            The Impulse configuration.

        Returns
        -------
        QueryBuilder
            The query builder instance with applied filters.

        Raises
        ------
        ValueError
            If tag filters are configured but ``source.container_tags_table``
            is not set.
        """
        query = db.query

        if config.container_filters is not None:
            has_tag_filters = len(config.container_filters.tag_filters) > 0

            if has_tag_filters and config.source.container_tags_table is None:
                raise ValueError(
                    "Tag filters require a container_tags_table to be configured "
                    "in `source`. Provide source.container_tags_table or remove "
                    "the tag filters."
                )

            tag_filter_expr = ReportEntityUtil.generate_tag_filters(
                query, config.container_filters.tag_filters
            )
            metric_filter_expr = ReportEntityUtil.generate_metric_filters(
                query, config.container_filters.metric_filters
            )
            query.where(tag_filter_expr, metric_filter_expr)

        return query

    @staticmethod
    def create_sink(config: ImpulseConfig) -> Sink:
        """
        Create a sink based on the provided configuration.

        Parameters
        ----------
        config : ImpulseConfig
            The Impulse configuration.

        Returns
        -------
        Sink
            The sink instance for report persistence.
        """
        return UnityCatalogSink(
            config=UnitySinkConfig(
                catalog_name=config.unity_sink.catalog,
                schema_name=config.unity_sink.schema,
                table_prefix=config.unity_sink.table_prefix,
            )
        )

    @staticmethod
    def create_solver(spark: SparkSession, config: ImpulseConfig) -> QuerySolver:
        """
        Create a query solver based on the provided configuration.
        Parameters
        ----------
        spark : SparkSession
            The Spark session to use for the solver.
        config : ImpulseConfig
            The configuration

        Returns
        -------
        QuerySolver
            An instance of the appropriate query solver based on the configuration.

        Raises
        ------
        ValueError
            If the solver type is unknown.
        """
        # DELTA_SOLVER and KEY_VALUE_STORE_SOLVER are deprecated aliases retained
        # for backward compatibility with existing report configs; all three
        # resolve to the unified DefaultSolver.
        match config.query_engine.solver:
            case Solvers.DEFAULT_SOLVER | Solvers.DELTA_SOLVER | Solvers.KEY_VALUE_STORE_SOLVER:
                return DefaultSolver(
                    spark,
                    config=config.query_engine.solver_config,
                    is_raw_data=config.query_engine.data_type is DataType.RAW,
                    drop_implausible_data=config.query_engine.drop_implausible_data,
                    raw_encoder=config.query_engine.raw_encoder,
                    enable_pushdown=config.query_engine.enable_pushdown,
                    pushdown_chunk_rows=config.query_engine.pushdown_chunk_rows,
                    disabled_pushdown_rules=config.query_engine.disabled_pushdown_rules,
                )
            case _:
                raise ValueError(
                    f"Unknown query engine solver: {config.query_engine.solver}. "
                    f"Supported: {Solvers.DEFAULT_SOLVER} (DELTA_SOLVER and "
                    f"KEY_VALUE_STORE_SOLVER are deprecated aliases)."
                )

    def get_sink_config(self) -> SinkConfig:
        """
        Get the current sink configuration.

        Returns
        -------
        SinkConfig
           The sink configuration associated with this report.

        Raises
        ------
        ValueError
            If no sink is configured (sinkless mode).
        """
        if not self._has_sink:
            raise ValueError("No sink configured. Cannot retrieve sink config in sinkless mode.")
        return self.sink.config

    def add_page(self, page: Page):
        """
        Add a page to the report.

        Parameters
        ----------
        page : Page
            The page to add.

        Returns
        -------
        None
        """
        self.pages.append(page)
        page.set_report_id(self.report_id)

    def add_event(self, event: Event):
        """
        Add an event to the report.

        Parameters
        ----------
        event : Event
            The event to add.

        Returns
        -------
        None

        Raises
        ------
        ValueError
            If the event is a ContainerEvent and a ContainerEvent already exists in the report,
            or if an event with the same name, ignoring case, has already been added (event
            names identify events in the fact and dimension tables and name the event's
            column in the solved data, which Spark resolves case-insensitively).
        """
        if isinstance(event, ContainerEvent) and any(
            isinstance(e, ContainerEvent) for e in self.events
        ):
            raise ValueError(
                "Only one ContainerEvent is allowed per report. "
                "A ContainerEvent has already been added to this report."
            )
        # Names are compared like Spark's case-insensitive column resolution.
        existing = next(
            (e for e in self.events if e.get_name().lower() == event.get_name().lower()), None
        )
        if existing is not None:
            raise ValueError(
                f"Cannot add event '{event.get_name()}': an event named "
                f"'{existing.get_name()}' has already been added to this report. "
                "Event names must be unique within a report, ignoring case."
            )
        self.events.append(event)
        event.set_report_id(self.report_id)
        if isinstance(event, TimeWindowEvent):
            # The windows are computed in the channel time frame, so it is part of the
            # event's (and its scoped aggregations') definition.
            solver_config = self.solver.config
            event.set_channel_time(
                solver_config.channel_time_unit,
                solver_config.channel_time_origin,
                solver_config.container_time_unit,
            )

    def get_events(self) -> list[Event]:
        """
        Get the list of events associated with the report.

        Returns
        -------
        list of Event
            List of events.
        """
        return self.events

    def get_events_dict(self) -> dict:
        """
        Get a dictionary of events part of the report keyed by event name.

        Returns
        -------
        dict
            Dictionary mapping event names to Event objects.
        """
        return {event.get_name(): event for event in self.events}

    def _group_events_by_type(self):
        """
        Group events by their type.

        Returns
        -------
        dict
            Dictionary mapping event type names to lists of events.
        """
        return group_selectables_by_type(self.events, EventType)

    def add_calculated_channel(self, channel):
        """
        Add a calculated channel to the report.

        The channel's ``channel_id`` is written in the type of the silver
        ``channel_id`` column (a string for string silver ids), so the silver
        ``channels`` schema is read once, when the first calculated channel is added.

        Parameters
        ----------
        channel : CalculatedChannel
            The calculated channel to add.

        Returns
        -------
        None

        Raises
        ------
        ValueError
            If the silver ``channel_id`` column is not an integer, long or string column.
        """
        # Ids follow the silver channel_id type, so set it before anything reads get_id().
        channel.set_channel_id_type(self._resolve_silver_channel_id_type())
        channel.set_report_id(self.report_id)
        self.calculated_channels.append(channel)

    def _resolve_silver_channel_id_type(self) -> T.DataType:
        """Return the silver ``channel_id`` type, reading the channels schema once."""
        if self._silver_channel_id_type is None:
            self._silver_channel_id_type = self.solver.channel_id_type(self.spark, self.query)
        return self._silver_channel_id_type

    def get_calculated_channels(self) -> list:
        """
        Get the list of calculated channels associated with the report.

        Returns
        -------
        list of CalculatedChannel
            List of calculated channels.
        """
        return self.calculated_channels

    def _validate_calculated_channel_id_type(self) -> None:
        """Raise if an existing calculated-channel table holds another ``channel_id`` type.

        Integer and long silver ids are stored as ``long``, string ids as ``string``. A table
        of the other kind can't take this report's ids: an incremental MERGE would cast them
        into it, no stored id would match ``get_id()`` again, and every channel would be
        recomputed on every run. Only incremental runs are checked: a full run overwrites
        these tables together with their schema. The check reads table schemas only and runs
        before container detection and the solve.

        Raises
        ------
        ValueError
            If the fact, dimension or metrics table of this ``table_prefix`` stores
            ``channel_id`` as a string and the silver ids aren't strings, or the other way
            round.
        """
        if self.sink is None or not self.calculated_channels:
            return
        channel_id_col = self.solver.config.channel_id_col
        silver_type = self._resolve_silver_channel_id_type()
        for channel_type in ChannelType:
            for uri in (
                self.sink.config.get_output_uri_fact_table(channel_type),
                self.sink.config.get_output_uri_dimension_table(channel_type),
                self.sink.config.get_output_uri_channel_metrics_table(channel_type),
            ):
                if not self.spark.catalog.tableExists(uri):
                    continue
                stored = self.spark.read.table(uri).schema[channel_id_col].dataType
                if isinstance(stored, T.StringType) != isinstance(silver_type, T.StringType):
                    raise ValueError(
                        f"{uri} stores channel_id as {stored.simpleString()}, but the silver "
                        f"channel_id of this report is {silver_type.simpleString()}. The "
                        "calculated-channel tables of a table_prefix hold one channel_id type: "
                        "run the report as a full run to rewrite them, write it to another "
                        "table_prefix, or drop its calculated-channel tables."
                    )

    def _validate_unique_calculated_channels(self):
        """
        Reject calculated channels that share a canonical identity.

        ``channel_id`` is derived from the identity, so two channels with the
        same identity would collide on the fact-table merge key
        ``(container_id, channel_id, tstart)`` and overwrite each other
        non-deterministically. Fail fast, naming the colliding identity and the
        offending channel names.

        Raises
        ------
        ValueError
            If any canonical identity appears on more than one registered
            calculated channel.
        """
        names_by_identity: dict[str, list[str]] = {}
        for channel in self.calculated_channels:
            names_by_identity.setdefault(channel.canonical_identity(), []).append(
                channel.get_name()
            )

        duplicates = {
            identity: names for identity, names in names_by_identity.items() if len(names) > 1
        }
        if duplicates:
            details = "; ".join(
                f"identity [{identity}] used by channels {names}"
                for identity, names in duplicates.items()
            )
            raise ValueError(
                "Calculated channels must have unique identities — each identity maps "
                f"to one channel_id and one set of fact rows. Duplicates found: {details}."
            )

    def _group_aggregations_by_type(self):
        """
        Group aggregations by their type.

        Returns
        -------
        dict
            Dictionary mapping aggregation type names to lists of aggregations.
        """
        aggregations = [agg for page in self.pages for agg in page.aggregations]
        return group_selectables_by_type(aggregations, AggregationType)

    def _validate_aggregation_events(self) -> None:
        """
        Validate that every aggregation's event is an event object added to the report.

        The event must be the registered object itself, not another object with the same
        name: the event fact is derived from the registered event, while the solve scopes the
        aggregation to its own event, so a differing copy would produce mismatched rows.

        Raises
        ------
        ValueError
            If an aggregation uses an event that was not added to the report via add_event(),
            or a different object with the name (ignoring case) of a registered event.
        """
        # Keyed like add_event's uniqueness check, so there is one event per key.
        registered_events = {event.get_name().lower(): event for event in self.events}

        unregistered_events = []

        for page in self.pages:
            for aggregation in page.aggregations:
                event = aggregation.get_event()
                if event is None:
                    continue
                registered = registered_events.get(event.get_name().lower())
                if registered is event:
                    continue
                if registered is not None:
                    unregistered_events.append(
                        f"Aggregation '{aggregation.get_name()}' uses an event named "
                        f"'{event.get_name()}' that is a different object from the registered "
                        f"event '{registered.get_name()}'. Pass the registered event (e.g. "
                        f"report.get_events_dict()[{registered.get_name()!r}])."
                    )
                else:
                    unregistered_events.append(
                        f"Aggregation '{aggregation.get_name()}' uses event "
                        f"'{event.get_name()}' which was not added to the report."
                    )

        if unregistered_events:
            error_message = (
                "The following aggregations reference events that are not registered with "
                "this report:\n" + "\n".join(f"  - {msg}" for msg in unregistered_events)
            )
            raise ValueError(error_message)

    def _validate_full_recalculation_scope(self) -> None:
        """Reject full-recalculation names that match no registered entity.

        Thin wrapper delegating to :func:`report_utils.validate_full_recalculation_scope`;
        supplies the report's registered entity names. Fails fast (mirroring
        :meth:`_validate_aggregation_events`) so typos or stale names surface
        immediately rather than silently recomputing nothing.

        Raises
        ------
        ValueError
            If any configured name does not match a registered entity of its kind.
        """
        validate_full_recalculation_scope(
            self.config,
            {
                "events": self.get_events(),
                "aggregations": [agg for page in self.pages for agg in page.aggregations],
                "calculated_channels": self.get_calculated_channels(),
            },
        )

    def persist_results(self, cleanup_temp_tables: bool | None = None):
        """Deprecated: use :meth:`run`, which determines and persists in one call.

        Persists the results of a prior :meth:`determine_report` call. Unlike :meth:`run`,
        it does not drain capped incremental batches.

        Parameters
        ----------
        cleanup_temp_tables : bool | None, optional
            Same as the :meth:`run` argument.
        """
        warnings.warn(_PERSIST_RESULTS_DEPRECATION_MSG, FutureWarning, stacklevel=2)
        self._persist_results(cleanup_temp_tables)

    @telemetry_logger("report", "persist_results")
    def _persist_results(self, cleanup_temp_tables: bool | None = None):
        """
        Persist report results using appropriate strategy based on definition changes.

        Uses tracked state from :meth:`_determine_report` to decide persistence strategy:
        - Changed definitions: replaceWhere (atomic delete + insert)
        - Unchanged definitions: MERGE (upsert)

        Parameters
        ----------
        cleanup_temp_tables : bool | None, optional
            Temp-table cleanup override, see :meth:`run`.

        Returns
        -------
        None
        """
        if not self._has_sink:
            return

        # Use tracked state from _determine_report
        changed_aggregation_ids = getattr(self, "_changed_aggregation_ids", {})
        changed_event_ids = getattr(self, "_changed_event_ids", {})
        changed_channel_ids = getattr(self, "_changed_channel_ids", {})

        if self._is_incremental:
            self._persist_incremental(
                changed_aggregation_ids, changed_event_ids, changed_channel_ids
            )
        else:
            self._persist_full()

        # Only drop the current run's temp tables once persistence has succeeded.
        if self._resolve_cleanup_temp_tables(cleanup_temp_tables):
            self._cleanup_temp_tables()

    def _resolve_cleanup_temp_tables(self, cleanup: bool | None) -> bool:
        """Resolve whether to drop temp tables: explicit arg wins, else config flag.

        ``self.config.unity_sink`` is guaranteed non-None when called, since
        ``_persist_results`` returns early unless a sink is configured.
        """
        if cleanup is not None:
            return cleanup
        return bool(self.config.unity_sink.cleanup_temp_tables)

    def _persist_full(self):
        """
        Persist results using full overwrite strategy.

        Returns
        -------
        None
        """
        storage_factory = WriterFactory(self.sink)

        # aggregation fact + dimension tables — grouped by output table so shared
        # tables (e.g. StatsAggregator + PointValueAggregator → stats_aggregator_fact)
        # are written together.
        persist_facts_full(self.aggregation_dfs, AggregationType, storage_factory)
        persist_dimensions_full(self.aggregation_metadata_dfs, AggregationType, storage_factory)

        # event fact + dimension tables — grouped by output table to handle mixed
        # event types sharing a table.
        persist_facts_full(self.event_dfs, EventType, storage_factory)
        persist_dimensions_full(self.event_metadata_dfs, EventType, storage_factory)

        # calculated channel fact + dimension tables
        persist_facts_full(self.calculated_channel_dfs, ChannelType, storage_factory)
        persist_dimensions_full(self.calculated_channel_metadata_dfs, ChannelType, storage_factory)

        # optional calculated channel metrics table (dynamic schema — stored
        # directly without the fixed-schema projecting writer)
        persist_channel_metrics(
            self.calculated_channel_metrics_dfs,
            ChannelType,
            self.sink,
            ReportEntityTransformer(),
            incremental=False,
        )

        # persist measurement dimensions
        if self.container_dimension_df:
            writer = storage_factory.create_container_dimension_writer()
            uri = writer.get_output_uri()
            writer.write(self.container_dimension_df, uri=uri)

        # persist channel mapping resolution dimension
        if self.channel_mapping_resolution_dimension_df is not None:
            writer = storage_factory.create_channel_mapping_resolution_dimension_writer()
            uri = writer.get_output_uri()
            writer.write(self.channel_mapping_resolution_dimension_df, uri=uri)

    def _persist_incremental(
        self,
        changed_aggregation_ids: dict[str, list[int]],
        changed_event_ids: dict[str, list[int]],
        changed_channel_ids: dict[str, list[int | str]] = None,
    ):
        """
        Persist results using incremental strategy.

        Uses MERGE for unchanged definitions and replaceWhere for changed definitions.

        Parameters
        ----------
        changed_aggregation_ids : dict[str, list[int]]
            Mapping of aggregation type to list of visual_ids with changed definitions.
        changed_event_ids : dict[str, list[int]]
            Mapping of event type to list of event_ids with changed definitions.
        changed_channel_ids : dict[str, list[int | str]], optional
            Mapping of channel type to list of channel_ids with changed definitions.

        Returns
        -------
        None
        """
        changed_channel_ids = changed_channel_ids or {}
        has_processed_containers = getattr(self, "_has_processed_containers", False)
        updated_container_ids = getattr(self, "_updated_container_ids", [])
        storage_factory = WriterFactory(self.sink)
        transformer = ReportEntityTransformer()

        def _transform(df, schema):
            return self._transform_for_persistence(df, schema, transformer)

        # Persist aggregation facts + dimensions. StatsAggregator and
        # PointValueAggregator share stats_aggregator_fact, so facts group by
        # table; merge keys are per-type (via _get_aggregation_merge_keys).
        persist_facts_incremental(
            self.aggregation_dfs,
            AggregationType,
            self.sink,
            _transform,
            id_column="visual_id",
            merge_keys=self._get_aggregation_merge_keys,
            changed_ids=changed_aggregation_ids,
            has_processed_containers=has_processed_containers,
            updated_container_ids=updated_container_ids,
        )
        persist_dimensions_incremental(
            self.aggregation_metadata_dfs,
            AggregationType,
            self.sink,
            _transform,
            merge_keys=["visual_id"],
        )

        # Persist event facts + dimensions. Mixed event types share
        # event_instance_fact, so facts group by table and union changed defs
        # before a single replaceWhere.
        persist_facts_incremental(
            self.event_dfs,
            EventType,
            self.sink,
            _transform,
            id_column="event_id",
            merge_keys=["container_id", "event_id", "event_instance_id"],
            changed_ids=changed_event_ids,
            has_processed_containers=has_processed_containers,
            updated_container_ids=updated_container_ids,
        )
        persist_dimensions_incremental(
            self.event_metadata_dfs,
            EventType,
            self.sink,
            _transform,
            merge_keys=["event_id"],
        )

        # Persist calculated channel facts + dimensions
        persist_facts_incremental(
            self.calculated_channel_dfs,
            ChannelType,
            self.sink,
            _transform,
            id_column="channel_id",
            merge_keys=["container_id", "channel_id", "tstart"],
            changed_ids=changed_channel_ids,
            has_processed_containers=has_processed_containers,
            updated_container_ids=updated_container_ids,
        )
        persist_dimensions_incremental(
            self.calculated_channel_metadata_dfs,
            ChannelType,
            self.sink,
            _transform,
            merge_keys=["channel_id"],
        )

        # Optional calculated channel metrics table (dynamic schema — merged
        # directly, scoping the delete-by-source to updated containers).
        persist_channel_metrics(
            self.calculated_channel_metrics_dfs,
            ChannelType,
            self.sink,
            transformer,
            incremental=True,
            updated_container_ids=updated_container_ids,
        )

        # Persist the measurement dimension LAST (as ``_persist_full`` does). It
        # holds the gold timestamp that container-update detection compares
        # against; the fact solves above are lazy, so writing it earlier would
        # bump that timestamp before they materialize and drop the containers
        # being reprocessed.
        if self.container_dimension_df:
            writer = storage_factory.create_container_dimension_writer()
            uri = writer.get_output_uri()
            # Add meta information and upsert directly (no schema transform needed)
            df_enriched = self.container_dimension_df.transform(transformer.add_meta_information)
            self.sink.upsert(df_enriched, uri, ["container_id"])

        # Persist channel mapping resolution dimension
        # (upsert by container_id, channel_id, channel_alias)
        if self.channel_mapping_resolution_dimension_df is not None:
            writer = storage_factory.create_channel_mapping_resolution_dimension_writer()
            uri = writer.get_output_uri()
            df_enriched = self.channel_mapping_resolution_dimension_df.transform(
                transformer.add_meta_information
            )
            solver_cfg = self.solver.config
            self.sink.upsert(
                df_enriched,
                uri,
                [
                    solver_cfg.container_id_col,
                    solver_cfg.channel_id_col,
                    solver_cfg.channel_alias_col,
                ],
            )

    def _transform_for_persistence(
        self,
        df: DataFrame,
        schema: T.StructType,
        transformer: "ReportEntityTransformer",
    ) -> DataFrame:
        """
        Transform DataFrame for persistence by selecting columns and adding metadata.

        Parameters
        ----------
        df : DataFrame
            Input DataFrame to transform.
        schema : StructType
            Schema defining columns to select.
        transformer : ReportEntityTransformer
            Transformer instance for data transformation.

        Returns
        -------
        DataFrame
            Transformed DataFrame ready for persistence.
        """

        return df.transform(transformer.select_relevant_columns(schema)).transform(
            transformer.add_meta_information
        )

    def _get_aggregation_merge_keys(self, agg_type: AggregationType) -> list[str]:
        """
        Get merge keys for the given aggregation type.

        Parameters
        ----------
        agg_type : AggregationType
            The aggregation type.

        Returns
        -------
        list[str]
            List of column names to use as merge keys.
        """
        merge_keys_map = {
            AggregationType.HISTOGRAM: ["container_id", "visual_id", "bin_ID"],
            AggregationType.HISTOGRAM2D: [
                "container_id",
                "visual_id",
                "x_bin_ID",
                "y_bin_ID",
            ],
            AggregationType.STATS_AGGREGATOR: [
                "container_id",
                "visual_id",
                "aggregation_label",
                "event_instance_id",
                "channel_name",
            ],
            AggregationType.POINT_VALUE_AGGREGATOR: [
                "container_id",
                "visual_id",
                "aggregation_label",
                "event_instance_id",
                "channel_name",
            ],
        }
        return merge_keys_map.get(agg_type, ["container_id", "visual_id"])

    def _cleanup_temp_tables(self) -> None:
        """Drop leftover ``__impulse_temp_*`` Delta tables from previous runs.

        Only applies when a sink is configured; in sinkless mode this is a no-op.
        """
        if not self._has_sink:
            return

        cleanup_temp_tables(
            self.spark,
            self.config.unity_sink.catalog,
            self.config.unity_sink.schema,
        )

    def _solve_expressions_batched(
        self,
        expressions: list[TimeSeriesExpression],
        pre_filtered_containers_df: DataFrame = None,
    ) -> DataFrame | None:
        """Solve all expressions in configurable batches and return a joined wide DataFrame.

        Delegates to :func:`solve_expressions_batched` in ``report_utils``.
        """
        return solve_expressions_batched(
            spark=self.spark,
            expressions=expressions,
            query=self.query,
            solver=self.solver,
            max_channels_per_batch=self.config.query_engine.max_channels_per_batch,
            has_sink=self._has_sink,
            catalog=getattr(self.config, "unity_sink", None) and self.config.unity_sink.catalog,
            schema=getattr(self.config, "unity_sink", None) and self.config.unity_sink.schema,
            pre_filtered_containers_df=pre_filtered_containers_df,
            max_containers_per_batch=self.config.query_engine.max_containers_per_batch,
        )

    def _solve_calculated_channels_batched(
        self,
        qe_channels: list,
        pre_filtered_containers_df: DataFrame = None,
    ) -> DataFrame | None:
        """Solve calculated channels in configurable batches; return the unioned rows.

        Narrow counterpart to :meth:`_solve_expressions_batched`; delegates to
        :func:`solve_calculated_channels_batched` in ``report_utils``.
        """
        return solve_calculated_channels_batched(
            spark=self.spark,
            qe_channels=qe_channels,
            query=self.query,
            solver=self.solver,
            max_channels_per_batch=self.config.query_engine.max_channels_per_batch,
            has_sink=self._has_sink,
            catalog=getattr(self.config, "unity_sink", None) and self.config.unity_sink.catalog,
            schema=getattr(self.config, "unity_sink", None) and self.config.unity_sink.schema,
            pre_filtered_containers_df=pre_filtered_containers_df,
            max_containers_per_batch=self.config.query_engine.max_containers_per_batch,
        )

    @telemetry_logger("report", "run")
    def run(
        self,
        is_incremental: bool = None,
        persist_results: bool = True,
        cleanup_temp_tables: bool | None = None,
    ):
        """Determine and persist a report, draining all container batches.

        The entry point for executing a report. Computes events, aggregations, calculated
        channels, and container dimensions, then writes them to the gold layer. Without a
        configured sink nothing is written.

        ``run(persist_results=False)`` is the compute-only path: results are left on the
        report's attributes (e.g. ``aggregation_dfs``, ``event_dfs``) for inspection. These
        are lazy DataFrames, so after a persisting run read the gold tables instead: an
        incremental run's attributes re-detect containers against the updated gold, a capped
        run's hold only the last batch, and ``cleanup_temp_tables`` drops the temp tables
        they read from.

        Supports incremental processing with definition-hash-based optimization:
        - Changed definitions trigger full reprocessing (all containers)
        - Unchanged definitions use incremental processing (only new/updated containers)

        With ``max_containers_per_batch`` set on an incremental run, ``run()`` loops: each
        iteration commits at most that many upserted containers, and the loop continues
        until a run observes at most that many remaining (the last batch clears the rest).
        After the first iteration all definition hashes are current, so later iterations
        recompute only unchanged entities over the next batch of new containers. Without a
        cap (or in full mode) it is a single determine+persist pass.

        Parameters
        ----------
        is_incremental : bool, optional
            Hint for processing mode. Overwritten by config when incremental
            config is provided.
            - True: Request incremental processing (if gold layer exists)
            - False: Force full processing
            - None: Use config value (default: full processing)
        persist_results : bool, optional
            When True (default), persist after determining and drain the batches. When
            False, determine once without persisting (no iteration — nothing commits, so
            the batch cannot advance).
        cleanup_temp_tables : bool | None, optional
            Whether to drop the batch-solving ``__impulse_temp_*`` tables from the
            sink schema after persistence completes successfully.
            - True/False: use this value, overriding the config flag.
            - None (default): fall back to ``config.unity_sink.cleanup_temp_tables``
              (which itself defaults to False).

        Raises
        ------
        ValueError
            On an incremental run, if an existing calculated-channel table of this
            ``table_prefix`` holds another ``channel_id`` type than the silver ``channel_id``
            (string ids into tables with integer ids, or the other way round; integer and
            long count as the same type). Raised before container detection and the solve.
            A full run rewrites those tables instead; alternatively use another
            ``table_prefix``, or drop those tables first.

        Notes
        -----
        If a batch is detected again unchanged after being persisted (no forward
        progress, e.g. a misconfigured ``gold_last_modified_column`` or containers
        excluded by ``container_filters`` that never yield a gold row), the loop would
        otherwise spin forever. ``run()`` detects the repeated batch, logs a warning
        naming the stuck containers, and stops (partial completion) rather than hanging.
        """
        previous_batch_ids = None
        while True:
            self._determine_report(is_incremental)
            if not persist_results:
                return
            self._persist_results(cleanup_temp_tables)
            # Stop once a run processed the remainder (uncapped upserted <= cap); also
            # covers no cap / full mode, where the flag stays False.
            if not self._more_batches_pending:
                return
            # Forward-progress guard: each iteration commits a deterministic batch (the
            # lowest ``cap`` container ids). If the just-persisted batch is detected again
            # unchanged, the persist removed nothing from detection, so the drain has
            # stalled and the loop would never terminate. Stop instead of hanging.
            current_batch_ids = frozenset(self._processed_container_ids or [])
            if current_batch_ids == previous_batch_ids:
                logger.warning(
                    "Incremental run stopped early: %d containers were detected again after "
                    "being persisted, so the run made no forward progress. First ids: %s. "
                    "Likely causes: a misconfigured gold_last_modified_column or containers that "
                    "produce no measurement_dimension row. Remaining containers were not processed.",
                    len(current_batch_ids),
                    sorted(current_batch_ids)[:10],
                )
                return
            previous_batch_ids = current_batch_ids

    def determine_report(self, is_incremental: bool = None):
        """Deprecated: use :meth:`run`, or ``run(persist_results=False)`` to compute only.

        Computes the report without persisting; results are accessible in the report's
        attributes.

        Parameters
        ----------
        is_incremental : bool, optional
            Same as the :meth:`run` argument.
        """
        warnings.warn(_DETERMINE_REPORT_DEPRECATION_MSG, FutureWarning, stacklevel=2)
        self._determine_report(is_incremental)

    @telemetry_logger("report", "determine_report")
    def _determine_report(self, is_incremental: bool = None):
        """
        Determine and process events, aggregations, and container dimensions for the report.
        Results are accessible in the report's attributes; :meth:`run` documents the modes.

        Parameters
        ----------
        is_incremental : bool, optional
            Processing-mode hint, see :meth:`run`.

        Returns
        -------
        None
        """
        # Validate that every aggregation references a registered event
        self._validate_aggregation_events()

        # Validate that any scoped full-recalculation names match registered entities
        self._validate_full_recalculation_scope()

        # Validate that calculated channels have unique identities
        self._validate_unique_calculated_channels()

        # Pin one consistent Delta snapshot of every configured silver input for
        # the whole run so mid-run table changes cannot leak across lazy stages
        # (issue #87).
        self.db.pin_versions(self.spark)

        # TODO: port unit-consistency sanity check from MDA Framework
        # (`mda_reporting/util/unit_sanity_check.py`). When a
        # `unit_conversion_table` is configured, walk all aggregation /
        # event expressions and emit a UserWarning for each aliased
        # selector whose source_unit differs from target_unit so the
        # caller knows to express formula constants in target units.

        # Clean up temp tables from previous runs
        self._cleanup_temp_tables()

        # Determine processing mode: config overrides signature, gold must exist
        self._is_incremental = self._resolve_is_incremental(is_incremental)

        # Detect containers to process (incremental mode only): new + updated.
        # ``_more_batches_pending`` tells run()'s batch loop whether more than one batch
        # of upserted containers remains; reset each call so it never carries stale state.
        pre_filtered_containers_df = None
        self._more_batches_pending = False
        # Ids of the capped batch this run processes; used by run()'s loop to detect a
        # stalled drain (the same batch recurring => no forward progress). Only populated
        # on capped incremental runs, the only runs where run() iterates.
        self._processed_container_ids = None
        # Whether this run has containers to process (gates whether fact tables are
        # written). Set from the collected batch under a cap, else probed with isEmpty();
        # defaults False (full mode without a cap / sinkless).
        self._has_processed_containers = False
        if self._is_incremental:
            # A full run rewrites the calculated-channel tables with their schema, so only an
            # incremental run can write ids of the wrong type into them.
            self._validate_calculated_channel_id_type()
            pre_filtered_containers_df = self._detect_upserted_containers()
            # Cap containers per run: committed containers get a fresh
            # measurement_dimension timestamp and drop out of the next run's detection,
            # so successive runs advance through the population.
            max_containers = self.config.query_engine.max_containers_per_batch
            if max_containers is not None and pre_filtered_containers_df is not None:
                (
                    pre_filtered_containers_df,
                    self._processed_container_ids,
                    self._more_batches_pending,
                ) = self._cap_upserted_batch(pre_filtered_containers_df, max_containers)
                self._has_processed_containers = bool(self._processed_container_ids)
            elif pre_filtered_containers_df is not None:
                self._has_processed_containers = not pre_filtered_containers_df.isEmpty()
        elif self.config.query_engine.max_containers_per_batch is not None:
            # Full mode with a cap: solve the full scoped population in one pass, chunked by
            # the cap for memory. Supplying the frame here lets the batched solve chunk it;
            # there is no cross-run deferral (``_more_batches_pending`` stays False).
            pre_filtered_containers_df = self._filtered_container_metrics()
            self._has_processed_containers = not pre_filtered_containers_df.isEmpty()

        # Updated container ids scope the delete-by-source; derived from the (capped)
        # upserted set (see _updated_containers_within), so a capped run never prunes
        # containers it did not reprocess.
        self._updated_container_ids = self._collect_container_ids(
            self._updated_containers_within(pre_filtered_containers_df)
            if self._is_incremental
            else None
        )

        # Container scope for CHANGED entities. Incremental: without a cap, None (all
        # containers); under a cap, all historical (gold) containers plus the capped new
        # ones (``_changed_scope``), so a definition change is re-applied to existing
        # containers while new containers beyond the cap are deferred. Full mode: the same
        # full frame as the unchanged solve (``_changed_scope`` is an incremental-cap
        # concept and must not run here).
        changed_pre_filtered_containers_df = (
            self._changed_scope(pre_filtered_containers_df)
            if self._is_incremental
            else pre_filtered_containers_df
        )

        hash_comparator = DefinitionHashComparator(self.spark)

        # Group events and aggregations by type
        events_by_type = self._group_events_by_type()
        aggs_by_type = self._group_aggregations_by_type()

        # Split changed/unchanged definitions
        changed_events_by_type, unchanged_events_by_type, self._changed_event_ids = (
            split_by_hash_change(
                events_by_type,
                EventType,
                self.sink,
                self.spark,
                hash_comparator,
                kind="event",
                force_recalc_names=full_recalc_names(self.config, "events"),
            )
        )
        changed_aggs_by_type, unchanged_aggs_by_type, self._changed_aggregation_ids = (
            split_by_hash_change(
                aggs_by_type,
                AggregationType,
                self.sink,
                self.spark,
                hash_comparator,
                kind="aggregation",
                force_recalc_names=full_recalc_names(self.config, "aggregations"),
            )
        )

        # Collect all solvable expressions. Container-boundary events (ContainerEvent,
        # TimeWindowEvent) resolve from container_metrics, not the channel solve.
        all_changed_expressions = collect_solvable_expressions(
            changed_events_by_type, EventType, exclude_cls=ContainerBoundaryEvent
        ) + collect_solvable_expressions(changed_aggs_by_type, AggregationType)
        all_unchanged_expressions = collect_solvable_expressions(
            unchanged_events_by_type, EventType, exclude_cls=ContainerBoundaryEvent
        ) + collect_solvable_expressions(unchanged_aggs_by_type, AggregationType)

        # Centralized solve
        changed_solved_df = self._solve_expressions_batched(
            all_changed_expressions,
            pre_filtered_containers_df=changed_pre_filtered_containers_df,
        )
        unchanged_solved_df = self._solve_expressions_batched(
            all_unchanged_expressions, pre_filtered_containers_df=pre_filtered_containers_df
        )

        # Dispatch events
        changed_event_dfs = dispatch_events(
            self.spark,
            changed_events_by_type,
            EventType,
            changed_solved_df,
            self.query,
            self.solver,
            changed_pre_filtered_containers_df,
            ContainerBoundaryEvent,
        )
        unchanged_event_dfs = dispatch_events(
            self.spark,
            unchanged_events_by_type,
            EventType,
            unchanged_solved_df,
            self.query,
            self.solver,
            pre_filtered_containers_df,
            ContainerBoundaryEvent,
        )

        # Merge event results into {type: {"changed": df, "unchanged": df}} and
        # build event dimensions from all (changed + unchanged) events.
        self.event_dfs = merge_changed_unchanged(changed_event_dfs, unchanged_event_dfs)
        self.event_metadata_dfs = build_metadata_dfs(events_by_type, EventType, self.spark)

        # Dispatch aggregations
        changed_agg_dfs = dispatch_aggregations(
            self.spark,
            changed_aggs_by_type,
            AggregationType,
            changed_solved_df,
        )
        unchanged_agg_dfs = dispatch_aggregations(
            self.spark,
            unchanged_aggs_by_type,
            AggregationType,
            unchanged_solved_df,
        )

        # Merge aggregation results and build aggregation dimensions from all.
        self.aggregation_dfs = merge_changed_unchanged(changed_agg_dfs, unchanged_agg_dfs)
        self.aggregation_metadata_dfs = build_metadata_dfs(
            aggs_by_type, AggregationType, self.spark
        )

        # Calculated channels: own narrow batched solve driven here (mirrors the
        # wide expression solve above), producing a narrow ``solved_df`` that each
        # channel type then shapes. Changed definitions recompute over the changed
        # scope (all containers, or gold+capped under a cap); unchanged ones over the
        # incrementally-detected subset.
        channels_by_type = group_selectables_by_type(self.calculated_channels, ChannelType)
        changed_channels_by_type, unchanged_channels_by_type, self._changed_channel_ids = (
            split_by_hash_change(
                channels_by_type,
                ChannelType,
                self.sink,
                self.spark,
                hash_comparator,
                kind="channel",
                force_recalc_names=full_recalc_names(self.config, "calculated_channels"),
            )
        )
        # Collect the query-engine channel expressions across types for the batched
        # solve (mirrors collect_solvable_expressions for aggregations/events).
        changed_channel_exprs = [
            c.expression for cs in changed_channels_by_type.values() for c in cs
        ]
        unchanged_channel_exprs = [
            c.expression for cs in unchanged_channels_by_type.values() for c in cs
        ]
        changed_channel_solved_df = self._solve_calculated_channels_batched(
            changed_channel_exprs, pre_filtered_containers_df=changed_pre_filtered_containers_df
        )
        unchanged_channel_solved_df = self._solve_calculated_channels_batched(
            unchanged_channel_exprs, pre_filtered_containers_df=pre_filtered_containers_df
        )
        changed_channel_dfs = dispatch_calculated_channels(
            self.spark,
            changed_channels_by_type,
            ChannelType,
            changed_channel_solved_df,
            solver_config=self.solver.config,
        )
        unchanged_channel_dfs = dispatch_calculated_channels(
            self.spark,
            unchanged_channels_by_type,
            ChannelType,
            unchanged_channel_solved_df,
            solver_config=self.solver.config,
        )
        self.calculated_channel_dfs = merge_changed_unchanged(
            changed_channel_dfs, unchanged_channel_dfs
        )
        self.calculated_channel_metadata_dfs = build_metadata_dfs(
            channels_by_type, ChannelType, self.spark
        )

        # Optionally derive a silver-shaped channel_metrics table from the fact
        # rows so the fact + metrics pair can serve as an Impulse silver source.
        # Identity/attribute columns are derived dynamically; the full per-type
        # channel list is passed to both buckets so changed/unchanged share a
        # schema (extra channels are ignored by the fact-driven left join).
        self.calculated_channel_metrics_dfs = {}
        if self.config.calculated_channels.emit_channel_metrics:
            cc = self.config.calculated_channels
            # Pass the full per-type channel list to both buckets so changed and
            # unchanged metrics share one schema (extra channels are dropped by the
            # fact-driven left join in determine_channel_metrics).
            changed_metrics = dispatch_calculated_channel_metrics(
                self.spark,
                channels_by_type,
                changed_channel_dfs,
                ChannelType,
                solver_config=self.solver.config,
                attribute_columns=cc.attribute_columns,
                kpis=cc.kpis,
            )
            unchanged_metrics = dispatch_calculated_channel_metrics(
                self.spark,
                channels_by_type,
                unchanged_channel_dfs,
                ChannelType,
                solver_config=self.solver.config,
                attribute_columns=cc.attribute_columns,
                kpis=cc.kpis,
            )
            self.calculated_channel_metrics_dfs = merge_changed_unchanged(
                changed_metrics, unchanged_metrics
            )

        # Determine container dimension
        self.container_dimension_df = ContainerDimension.get_dimension(
            spark=self.spark,
            query=self.query,
            solver=self.solver,
            config=self.config,
            pre_filtered_containers_df=pre_filtered_containers_df,
        )

        # Determine channel mapping resolution dimension.
        # Mirror the fact split: aliases from changed definitions resolve over the
        # changed scope (all containers, or gold+capped under a cap), aliases only in
        # unchanged definitions stay scoped to the incrementally-detected containers.
        changed_aliased_selectors = TimeSeriesExpression.collect_selectors(
            all_changed_expressions,
            uses_alias=True,
        )
        unchanged_aliased_selectors = TimeSeriesExpression.collect_selectors(
            all_unchanged_expressions,
            uses_alias=True,
        )
        self.channel_mapping_resolution_dimension_df = (
            ChannelMappingResolutionDimension.get_dimension_for_scopes(
                spark=self.spark,
                query=self.query,
                solver=self.solver,
                changed_aliased_selectors=changed_aliased_selectors,
                unchanged_aliased_selectors=unchanged_aliased_selectors,
                pre_filtered_containers_df=pre_filtered_containers_df,
                changed_pre_filtered_containers_df=changed_pre_filtered_containers_df,
            )
        )

    def _resolve_is_incremental(self, is_incremental: bool = None) -> bool:
        """
        Resolve the processing mode considering signature, config, and gold layer.

        Priority order:
        1. Gold layer must exist for any incremental processing — no gold → FULL
        2. Config overrides the ``is_incremental`` signature when present
        3. ``enabled=True`` takes precedence over ``processing_mode``
        4. Signature parameter (``is_incremental``) used when no config exists
        5. Default (no config, no signature): FULL processing

        Parameters
        ----------
        is_incremental : bool, optional
            Hint from the caller. Overridden by config when incremental
            config is provided.

        Returns
        -------
        bool
            True for incremental processing, False for full processing.
        """
        # Rule 1: No gold layer → FULL, EXCEPT the bootstrap of a capped incremental
        # config. With a cap, the first run must process at most N containers and defer
        # the rest, so it runs incrementally over all containers as "new" (see
        # ``_detect_upserted_containers``) rather than computing the whole population.
        # A non-capped incremental config still bootstraps in full mode (nothing to batch).
        if not self._gold_layer_exists():
            return bool(
                hasattr(self, "config")
                and getattr(self.config, "incremental", None) is not None
                and self.config.incremental.enabled
                and self.config.query_engine.max_containers_per_batch is not None
            )

        if not hasattr(self, "config") and is_incremental is not None:
            return is_incremental

        # Rule 2 & 3: Config overrides signature when provided
        has_incremental_config = (
            hasattr(self.config, "incremental") and self.config.incremental is not None
        )

        if has_incremental_config:
            # enabled=True → incremental, enabled=False → FULL (processing_mode is not checked)
            return bool(self.config.incremental.enabled)

        # No config: use signature parameter
        # Rule 4: is_incremental=True → incremental (gold exists)
        # Rule 5: is_incremental=None or False → FULL
        if is_incremental is None:
            return False

        return is_incremental

    def _gold_layer_exists(self) -> bool:
        """
        Check whether the gold layer measurement dimension table exists.

        Used by AUTO processing mode to decide between incremental and full
        processing on the first vs. subsequent runs.

        Returns
        -------
        bool
            True if the gold measurement dimension table exists.
        """
        if not self._has_sink:
            return False
        measurement_dim_table = self.sink.config.get_output_uri_measurement_dimensions_table()
        return self.spark.catalog.tableExists(measurement_dim_table)

    def _cap_upserted_batch(
        self, upserted_df: DataFrame, max_containers: int
    ) -> tuple[DataFrame, list, bool]:
        """Take at most ``max_containers`` upserted containers.

        ``upserted_df`` is already produced from the solver's report-eligible container
        pipeline. Ordering by ``container_id`` and collecting one id past the cap answers
        both which containers this batch commits and whether more eligible containers remain.

        Returns
        -------
        tuple[DataFrame, list, bool]
            ``(capped_containers_df, batch_ids, more_pending)``.
        """
        container_id_col = self.solver.config.container_id_col
        batch_ids = [
            row[container_id_col]
            for row in upserted_df.select(container_id_col)
            .distinct()
            .orderBy(container_id_col)
            .limit(max_containers + 1)
            .collect()
        ]
        more_pending = len(batch_ids) > max_containers
        batch_ids = batch_ids[:max_containers]
        capped_df = upserted_df.where(F.col(container_id_col).isin(batch_ids))
        return capped_df, batch_ids, more_pending

    def _filtered_container_metrics(
        self, pre_filtered_containers_df: DataFrame = None
    ) -> DataFrame:
        """Resolve container metrics through the public solver container pipeline."""
        container_tags_df = self.solver.filter_container_tags(self.spark, self.query)
        return self.solver.filter_container_metrics(
            self.spark, self.query, container_tags_df, pre_filtered_containers_df
        )

    def _detect_upserted_containers(self) -> DataFrame | None:
        """
        Detect new and updated containers for incremental processing.

        Uses ``silver_last_modified_column`` and ``gold_last_modified_column``
        from the incremental config to parameterize the timestamp columns
        used for freshness comparison.  Falls back to ``"last_modified"``
        when no incremental config is present.

        When the gold layer does not exist yet, every silver container is "new",
        so all of them are returned (the capped-incremental bootstrap; this method
        is only reached in incremental mode). Returns None only in sinkless mode
        (no sink configured).

        Returns
        -------
        DataFrame | None
            Containers to process (new + updated, or all silver containers on the
            bootstrap first run), or None in sinkless mode.
        """
        args = self._container_detection_args()
        if args is None:
            return None
        detector, silver_containers, measurement_dim_table, silver_col, gold_col = args
        # Bootstrap of a capped incremental config (this method is only reached with
        # ``_is_incremental`` True, and Rule 1 only makes that True on no gold when a cap
        # is set): gold doesn't exist yet, so every silver container is "new". Return them
        # all so the cap can slice the first batch; the detector would otherwise signal
        # full processing by returning None on a missing gold table.
        if not self._gold_layer_exists():
            return silver_containers
        return detector.detect_upserted_containers(
            silver_containers,
            measurement_dim_table,
            silver_last_modified_col=silver_col,
            gold_last_modified_col=gold_col,
        )

    def _updated_containers_within(self, containers_df: DataFrame | None) -> DataFrame | None:
        """Updated containers within the run's (capped) upserted set, for delete scoping.

        Delegates to ``ContainerUpsertDetector.updated_within``. Returns None in
        sinkless mode or when ``containers_df`` is None.
        """
        if containers_df is None:
            return None
        args = self._container_detection_args()
        if args is None:
            return None
        _detector, _silver_containers, measurement_dim_table, _silver_col, _gold_col = args
        return _detector.updated_within(containers_df, measurement_dim_table)

    def _changed_scope(self, capped_upserted_df: DataFrame | None) -> DataFrame | None:
        """Container scope for CHANGED entities under a cap.

        All historical (gold) containers plus the capped upserted set, so a definition
        change is re-applied to existing containers while new containers beyond the cap
        are deferred (they have no gold rows, so the global changed-entity delete cannot
        orphan them). Returns None (all containers, today's behavior) when no cap is set
        or the run is not incremental.
        """
        if self.config.query_engine.max_containers_per_batch is None or capped_upserted_df is None:
            return None
        args = self._container_detection_args()
        if args is None:
            return None
        _detector, silver_containers, measurement_dim_table, _silver_col, _gold_col = args
        # Bootstrap: no gold table yet, so there are no historical containers to fold in —
        # the changed scope is exactly the capped new set. (Also avoids reading a table
        # that does not exist.)
        if not self._gold_layer_exists():
            return capped_upserted_df
        gold_ids = self.spark.read.table(measurement_dim_table).select("container_id")
        allowed = gold_ids.unionByName(capped_upserted_df.select("container_id")).distinct()
        # Full container_metrics rows for the allowed ids, not just the ids: downstream uses this
        # frame as the container_metrics source, so it needs all columns. ``allowed`` has only
        # ``container_id``.
        return silver_containers.join(allowed, on="container_id", how="inner")

    def _container_detection_args(self):
        """Shared inputs for container detection, or None in sinkless mode.

        Returns
        -------
        tuple | None
            ``(detector, silver_containers_df, measurement_dim_table, silver_col,
            gold_col)`` — the freshness column names come from the incremental
            config (default ``"last_modified"``). None when no sink is configured.
        """
        if not self._has_sink:
            return None
        detector = ContainerUpsertDetector(self.spark)
        # Read container_metrics through the solver's public container pipeline, so
        # detection joins on the internal ``container_id`` and sees the same report-eligible
        # container universe as the solve. Reading the raw table here would break configs
        # that remap the physical container-id column (#99).
        silver_containers = self._filtered_container_metrics()
        measurement_dim_table = self.sink.config.get_output_uri_measurement_dimensions_table()

        silver_col = "last_modified"
        gold_col = "last_modified"
        if hasattr(self.config, "incremental") and self.config.incremental is not None:
            silver_col = self.config.incremental.silver_last_modified_column
            gold_col = self.config.incremental.gold_last_modified_column

        return detector, silver_containers, measurement_dim_table, silver_col, gold_col

    @staticmethod
    def _collect_container_ids(containers_df: DataFrame | None) -> list:
        """Collect ``container_id`` values from a detected-containers DataFrame.

        Parameters
        ----------
        containers_df : DataFrame | None
            A detected-containers DataFrame (silver schema, includes
            ``container_id``), or None.

        Returns
        -------
        list
            Container id values (empty when None).
        """
        if containers_df is None:
            return []
        return [row["container_id"] for row in containers_df.select("container_id").collect()]
