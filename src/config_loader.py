"""
Configuration loader for the pipeline.

Reads YAML configuration and provides typed access to pipeline settings.
"""

import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

logger = logging.getLogger(__name__)


class PipelineConfig:
    """Typed wrapper around the YAML pipeline configuration."""

    def __init__(self, raw: Dict[str, Any]) -> None:
        self._raw = raw

    @classmethod
    def from_yaml(cls, path: str) -> "PipelineConfig":
        """Load configuration from a YAML file.

        Args:
            path: Path to the YAML configuration file.

        Returns:
            PipelineConfig instance.

        Raises:
            FileNotFoundError: If the config file does not exist.
        """
        config_path = Path(path)
        if not config_path.exists():
            raise FileNotFoundError(f"Config file not found: {path}")
        with open(config_path) as f:
            raw = yaml.safe_load(f)
        logger.info("Loaded config from: %s", path)
        return cls(raw)

    @property
    def catalog(self) -> Dict[str, Any]:
        return self._raw.get("catalog", {})

    @property
    def table_database(self) -> str:
        return self._raw["table"]["database"]

    @property
    def table_name(self) -> str:
        return self._raw["table"]["name"]

    @property
    def bucket_count(self) -> Optional[int]:
        return self._raw["table"].get("bucket_count")

    @property
    def primary_keys(self) -> Optional[List[str]]:
        keys = self._raw["table"].get("primary_keys")
        return keys if keys else None

    @property
    def columns(self) -> List[Dict[str, str]]:
        return self._raw["schema"]["columns"]

    @property
    def filter_config(self) -> Optional[Dict[str, Any]]:
        return self._raw.get("read", {}).get("filter")

    @property
    def projection(self) -> Optional[List[str]]:
        return self._raw.get("read", {}).get("projection")

    @property
    def ray_num_cpus(self) -> Optional[int]:
        return self._raw.get("ray", {}).get("num_cpus")

    @property
    def ray_groupby_column(self) -> Optional[str]:
        return self._raw.get("ray", {}).get("groupby_column")

    @property
    def ray_aggregation_column(self) -> Optional[str]:
        return self._raw.get("ray", {}).get("aggregation_column")

    @property
    def ray_aggregation_function(self) -> str:
        return self._raw.get("ray", {}).get("aggregation_function", "sum")
