"""Tests for configuration loading."""

import tempfile
from pathlib import Path

import pytest
import yaml

from src.config_loader import PipelineConfig


@pytest.fixture
def sample_config_path():
    config = {
        "catalog": {"metastore": "filesystem", "warehouse": "/tmp/test"},
        "table": {
            "database": "test_db",
            "name": "test_table",
            "bucket_count": 2,
            "primary_keys": ["id"],
        },
        "schema": {
            "columns": [
                {"name": "id", "type": "int64"},
                {"name": "value", "type": "float64"},
            ]
        },
        "read": {
            "filter": {"field": "value", "operator": "greater_than", "literal": 10.0},
            "projection": ["id", "value"],
        },
        "ray": {
            "num_cpus": 2,
            "groupby_column": "id",
            "aggregation_column": "value",
            "aggregation_function": "sum",
        },
    }
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        yaml.dump(config, f)
        return f.name


class TestPipelineConfig:
    def test_load(self, sample_config_path):
        config = PipelineConfig.from_yaml(sample_config_path)
        assert config.table_database == "test_db"
        assert config.table_name == "test_table"
        assert config.bucket_count == 2
        assert config.primary_keys == ["id"]
        assert len(config.columns) == 2

    def test_filter_config(self, sample_config_path):
        config = PipelineConfig.from_yaml(sample_config_path)
        f = config.filter_config
        assert f["field"] == "value"
        assert f["operator"] == "greater_than"

    def test_projection(self, sample_config_path):
        config = PipelineConfig.from_yaml(sample_config_path)
        assert config.projection == ["id", "value"]

    def test_ray_config(self, sample_config_path):
        config = PipelineConfig.from_yaml(sample_config_path)
        assert config.ray_num_cpus == 2
        assert config.ray_groupby_column == "id"
        assert config.ray_aggregation_function == "sum"

    def test_missing_file_raises(self):
        with pytest.raises(FileNotFoundError):
            PipelineConfig.from_yaml("/nonexistent/path.yaml")
