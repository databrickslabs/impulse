---
sidebar_label: channel_types
title: impulse_reporting.channels.channel_types
---

## ChannelType

```python
class ChannelType(Enum)
```

Enumeration of available calculated-channel types.

Mirrors `EventType` / `AggregationType`: maps each enum member
to its class and resolves the associated gold fact/dimension table names and
schemas.

**Attributes**:

- `CALCULATED_CHANNEL` (`CalculatedChannel`): Derived-channel type computed via ``solve_calculated_channels``.

#### get\_fact\_table\_name

```python
def get_fact_table_name() -> str
```

Get the fact table name for the channel type.

**Returns**:

`str`: The name of the fact table associated with this channel type.

**Raises**:

- `ValueError`: If the channel type is not supported.

#### get\_fact\_schema

```python
def get_fact_schema() -> StructType
```

Get the fact schema for the channel type.

**Returns**:

`StructType`: The PySpark schema structure for this channel type.

**Raises**:

- `ValueError`: If the channel type is not supported.

#### get\_dimension\_table\_name

```python
def get_dimension_table_name() -> str
```

Get the dimension table name for the channel type.

**Returns**:

`str`: The name of the dimension table associated with this channel type.

**Raises**:

- `ValueError`: If the channel type is not supported.

#### get\_metrics\_table\_name

```python
def get_metrics_table_name() -> str
```

Get the (optional) channel-metrics table name for the channel type.

This table mirrors the silver-layer ``channel_metrics`` table so the
calculated-channel fact + metrics pair can serve as an Impulse silver
source.  Unlike the fact/dimension tables it has **no** fixed schema
constant: identity/attribute columns are derived dynamically per report
(see `CalculatedChannel.determine_channel_metrics`).

**Returns**:

`str`: The name of the channel-metrics table associated with this channel type.

**Raises**:

- `ValueError`: If the channel type is not supported.

#### get\_dimension\_schema

```python
def get_dimension_schema() -> StructType
```

Get the dimension schema for the channel type.

**Returns**:

`StructType`: The PySpark schema structure for this channel type.

**Raises**:

- `ValueError`: If the channel type is not supported.

#### get\_any\_for\_fact\_table

```python
def get_any_for_fact_table(cls, table_name: str) -> "ChannelType"
```

Return the first ChannelType whose fact table name matches.

**Arguments**:

- `table_name` (`str`): Fact table name to look up.

**Returns**:

`ChannelType`

**Raises**:

- `ValueError`: If no ChannelType matches the given table name.

#### get\_any\_for\_metrics\_table

```python
def get_any_for_metrics_table(cls, table_name: str) -> "ChannelType"
```

Return the first ChannelType whose metrics table name matches.

**Arguments**:

- `table_name` (`str`): Metrics table name to look up.

**Returns**:

`ChannelType`

**Raises**:

- `ValueError`: If no ChannelType matches the given table name.

#### get\_any\_for\_dimension\_table

```python
def get_any_for_dimension_table(cls, table_name: str) -> "ChannelType"
```

Return the first ChannelType whose dimension table name matches.

**Arguments**:

- `table_name` (`str`): Dimension table name to look up.

**Returns**:

`ChannelType`

**Raises**:

- `ValueError`: If no ChannelType matches the given table name.

