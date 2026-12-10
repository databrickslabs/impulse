---
sidebar_label: container_boundary_event
title: impulse_reporting.events.container_boundary_event
---

ContainerBoundaryEvent — base for events derived from container boundaries.


## ContainerBoundaryEvent

```python
class ContainerBoundaryEvent(Event)
```

Base class for events whose instances are derived from container boundaries.

The instances are resolved from ``container_metrics`` (``start_ts`` / ``stop_ts``)
via the solver's filter pipeline instead of the centralized channel solve, so every
filtered container yields instances regardless of its channel data.  The report
therefore excludes these event types from the solvable expressions and dispatches
them with ``query`` / ``solver`` rather than ``solved_df``.

Subclasses set ``description`` and ``attributes`` (via :meth:`_normalize_attributes`),
and ``required_channels`` when they have any; :meth:`as_dict` writes them to
``event_dimension``.


#### as\_dict

```python
def as_dict() -> dict
```

Return the event's ``event_dimension`` row as a dictionary.

**Returns**:

`dict`: Event metadata keyed by the ``event_dimension`` column names.

#### get\_id

```python
def get_id() -> int
```

Return a unique identifier derived from the event name.

**Returns**:

`int`: Positive 32-bit integer identifier.

#### as\_spark\_row

```python
def as_spark_row() -> Row
```

Return a Spark ``Row`` representation of :meth:`as_dict`.

**Returns**:

`Row`: 

#### determine\_metadata\_df

```python
def determine_metadata_df(cls, spark: SparkSession,
                          events: list[ContainerBoundaryEvent]) -> DataFrame
```

Create a Spark DataFrame containing event metadata.

**Arguments**:

- `spark` (`SparkSession`): Active Spark session.
- `events` (`list of ContainerBoundaryEvent`): Events of one container-boundary type.

**Returns**:

`DataFrame`: Spark DataFrame matching ``EVENT_DIMENSION_SCHEMA``.

#### resolve\_container\_metrics

```python
def resolve_container_metrics(
        spark: SparkSession,
        query: QueryBuilder,
        solver: QuerySolver,
        pre_filtered_containers_df: DataFrame = None) -> DataFrame
```

Resolve the filtered containers' metrics via the solver filter pipeline.

**Arguments**:

- `spark` (`SparkSession`): Active Spark session.
- `query` (`QueryBuilder`): Query builder with filters applied.
- `solver` (`QuerySolver`): Solver whose filter pipeline is used for container resolution.
- `pre_filtered_containers_df` (`DataFrame`): Pre-filtered containers for incremental processing.

**Returns**:

`DataFrame`: Column-mapped ``container_metrics`` rows of the matching containers, with the
original ``start_ts`` / ``stop_ts``.

