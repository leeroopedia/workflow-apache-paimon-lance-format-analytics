"""Tests for the Lance schema builder."""

import pytest
import pyarrow as pa

from src.schema.lance_schema import build_lance_schema, pyarrow_type_from_string


class TestPyarrowTypeFromString:
    def test_basic_types(self):
        assert pyarrow_type_from_string("int64") == pa.int64()
        assert pyarrow_type_from_string("string") == pa.string()
        assert pyarrow_type_from_string("float64") == pa.float64()
        assert pyarrow_type_from_string("bool") == pa.bool_()

    def test_case_insensitive(self):
        assert pyarrow_type_from_string("INT64") == pa.int64()
        assert pyarrow_type_from_string("String") == pa.string()

    def test_unknown_type_raises(self):
        with pytest.raises(ValueError, match="Unknown type"):
            pyarrow_type_from_string("complex128")


class TestBuildLanceSchema:
    def test_basic_schema(self):
        columns = [
            {"name": "id", "type": "int64"},
            {"name": "value", "type": "float64"},
        ]
        schema = build_lance_schema(columns)
        assert schema is not None

    def test_with_primary_keys(self):
        columns = [
            {"name": "id", "type": "int64"},
            {"name": "name", "type": "string"},
        ]
        schema = build_lance_schema(columns, primary_keys=["id"])
        assert schema is not None

    def test_with_bucket_count(self):
        columns = [{"name": "id", "type": "int64"}]
        schema = build_lance_schema(columns, bucket_count=4)
        assert schema is not None
