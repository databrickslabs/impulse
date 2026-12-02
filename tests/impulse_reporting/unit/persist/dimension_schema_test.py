"""Unit tests for dimension schemas with definition_hash field."""

import pytest
from pyspark.sql.types import IntegerType, LongType, StringType

from impulse_reporting.persist.dimension_schema import (
    CALCULATED_CHANNEL_DIMENSION_SCHEMA,
    EVENT_DIMENSION_SCHEMA,
    HISTOGRAM2D_DIMENSION_SCHEMA,
    HISTOGRAM_DIMENSION_SCHEMA,
    calculated_channel_dimension_schema,
)


class TestHistogramDimensionSchema:
    """Test suite for HISTOGRAM_DIMENSION_SCHEMA."""

    def test_has_definition_hash_field(self):
        """Test that schema contains definition_hash field."""
        field_names = [field.name for field in HISTOGRAM_DIMENSION_SCHEMA.fields]
        assert "definition_hash" in field_names

    def test_definition_hash_is_long_type(self):
        """Test that definition_hash field is LongType."""
        field = next(f for f in HISTOGRAM_DIMENSION_SCHEMA.fields if f.name == "definition_hash")
        assert isinstance(field.dataType, LongType)

    def test_definition_hash_is_nullable(self):
        """Test that definition_hash field is nullable."""
        field = next(f for f in HISTOGRAM_DIMENSION_SCHEMA.fields if f.name == "definition_hash")
        assert field.nullable is True


class TestHistogram2DDimensionSchema:
    """Test suite for HISTOGRAM2D_DIMENSION_SCHEMA."""

    def test_has_definition_hash_field(self):
        """Test that schema contains definition_hash field."""
        field_names = [field.name for field in HISTOGRAM2D_DIMENSION_SCHEMA.fields]
        assert "definition_hash" in field_names

    def test_definition_hash_is_long_type(self):
        """Test that definition_hash field is LongType."""
        field = next(f for f in HISTOGRAM2D_DIMENSION_SCHEMA.fields if f.name == "definition_hash")
        assert isinstance(field.dataType, LongType)

    def test_definition_hash_is_nullable(self):
        """Test that definition_hash field is nullable."""
        field = next(f for f in HISTOGRAM2D_DIMENSION_SCHEMA.fields if f.name == "definition_hash")
        assert field.nullable is True


class TestEventDimensionSchema:
    """Test suite for EVENT_DIMENSION_SCHEMA."""

    def test_has_definition_hash_field(self):
        """Test that schema contains definition_hash field."""
        field_names = [field.name for field in EVENT_DIMENSION_SCHEMA.fields]
        assert "definition_hash" in field_names

    def test_has_event_type_field(self):
        """Test that schema contains event_type field."""
        field_names = [field.name for field in EVENT_DIMENSION_SCHEMA.fields]
        assert "event_type" in field_names

    def test_definition_hash_is_long_type(self):
        """Test that definition_hash field is LongType."""
        field = next(f for f in EVENT_DIMENSION_SCHEMA.fields if f.name == "definition_hash")
        assert isinstance(field.dataType, LongType)

    def test_definition_hash_is_nullable(self):
        """Test that definition_hash field is nullable."""
        field = next(f for f in EVENT_DIMENSION_SCHEMA.fields if f.name == "definition_hash")
        assert field.nullable is True


class TestCalculatedChannelDimensionSchema:
    """``channel_id`` of the calculated-channel dimension follows the silver id type."""

    @pytest.mark.parametrize("dtype", [IntegerType(), LongType()])
    def test_integer_sources_keep_the_long_schema(self, dtype):
        assert calculated_channel_dimension_schema(dtype) == CALCULATED_CHANNEL_DIMENSION_SCHEMA

    def test_string_source_retypes_only_channel_id(self):
        schema = calculated_channel_dimension_schema(StringType())
        assert schema["channel_id"].dataType == StringType()
        assert schema["channel_id"].nullable is False
        others = [f for f in schema.fields if f.name != "channel_id"]
        assert others == [
            f for f in CALCULATED_CHANNEL_DIMENSION_SCHEMA.fields if f.name != "channel_id"
        ]
        assert schema.fieldNames() == CALCULATED_CHANNEL_DIMENSION_SCHEMA.fieldNames()
        # The shared constant itself is not modified.
        assert CALCULATED_CHANNEL_DIMENSION_SCHEMA["channel_id"].dataType == LongType()
