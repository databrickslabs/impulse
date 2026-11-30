from pyspark.sql.types import (
    ArrayType,
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

HISTOGRAM_DIMENSION_SCHEMA = StructType(
    [
        StructField("visual_id", IntegerType(), True),
        StructField("report_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("page_number", IntegerType(), True),
        StructField("description", StringType(), True),
        StructField("agg_type", StringType(), True),
        StructField("bins", ArrayType(DoubleType(), False), True),
        StructField("channel_name", StringType(), True),
        StructField("signal_expression", StringType(), True),
        StructField("weights_channel_name", StringType(), True),
        StructField("weights_expression", StringType(), True),
        StructField("values_unit", StringType(), True),
        StructField("bins_unit", StringType(), True),
        StructField("definition_hash", LongType(), True),
    ]
)

HISTOGRAM2D_DIMENSION_SCHEMA = StructType(
    [
        StructField("visual_id", IntegerType(), True),
        StructField("report_id", IntegerType(), True),
        StructField("page_number", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("description", StringType(), True),
        StructField("agg_type", StringType(), True),
        StructField("x_bins", ArrayType(DoubleType(), False), True),
        StructField("y_bins", ArrayType(DoubleType(), False), True),
        StructField("x_channel_name", StringType(), True),
        StructField("x_signal_expression", StringType(), True),
        StructField("y_channel_name", StringType(), True),
        StructField("y_signal_expression", StringType(), True),
        StructField("weights_channel_name", StringType(), True),
        StructField("weights_expression", StringType(), True),
        StructField("values_unit", StringType(), True),
        StructField("x_bins_unit", StringType(), True),
        StructField("y_bins_unit", StringType(), True),
        StructField("definition_hash", LongType(), True),
    ]
)

EVENT_DIMENSION_SCHEMA = StructType(
    [
        StructField("event_id", IntegerType(), False),
        StructField("report_id", IntegerType(), False),
        StructField("event_type", StringType(), True),
        StructField("event_name", StringType(), True),
        StructField("event_description", StringType(), True),
        StructField("required_channels", ArrayType(StringType()), True),
        StructField("event_expression", StringType(), True),
        StructField("definition_hash", LongType(), True),
        StructField("attributes", MapType(StringType(), StringType()), True),
    ]
)

STATS_AGGREGATOR_DIMENSION_SCHEMA = StructType(
    [
        StructField("visual_id", IntegerType(), False),
        StructField("report_id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("page_number", IntegerType(), True),
        StructField("description", StringType(), True),
        StructField("agg_type", StringType(), True),
        StructField("statistics", ArrayType(StringType()), True),
        StructField("channel_names", ArrayType(StringType()), True),
        StructField("signal_expressions", ArrayType(StringType()), True),
        StructField("values_unit", StringType(), True),
        StructField("definition_hash", LongType(), True),
    ]
)

# Metadata for calculated channels. ``channel_id`` is the deterministic entity id
# (identical to the fact's channel_id), ``definition_hash`` drives incremental
# reprocessing, and ``identity`` is a ``MapType(string, string)`` holding the full
# identity dict — self-describing, with no fixed per-key columns.
CALCULATED_CHANNEL_DIMENSION_SCHEMA = StructType(
    [
        StructField("channel_id", LongType(), False),
        StructField("report_id", IntegerType(), False),
        StructField("channel_type", StringType(), True),
        StructField("channel_description", StringType(), True),
        StructField("channel_expression", StringType(), True),
        StructField("identity", MapType(StringType(), StringType()), True),
        StructField("definition_hash", LongType(), True),
        StructField("attributes", MapType(StringType(), StringType()), True),
    ]
)


def calculated_channel_dimension_schema(channel_id_type: DataType) -> StructType:
    """Return the calculated-channel dimension schema for the silver ``channel_id`` type.

    Calculated-channel ids follow the silver ``channel_id`` type (see
    ``CalculatedChannel.set_channel_id_type``). Integer and long sources keep the
    ``long`` ``channel_id`` of :data:`CALCULATED_CHANNEL_DIMENSION_SCHEMA`; string
    sources get a ``string`` ``channel_id``.

    Parameters
    ----------
    channel_id_type : pyspark.sql.types.DataType
        Type of the silver ``channel_id`` column.

    Returns
    -------
    StructType
        The dimension schema with ``channel_id`` typed accordingly.
    """
    if not isinstance(channel_id_type, StringType):
        return CALCULATED_CHANNEL_DIMENSION_SCHEMA
    return StructType(
        [
            StructField(f.name, StringType(), f.nullable) if f.name == "channel_id" else f
            for f in CALCULATED_CHANNEL_DIMENSION_SCHEMA.fields
        ]
    )
