#!/usr/bin/env python3
"""
Write data to a Lance-format Paimon table.

Reads data from a CSV file (or uses built-in sample data) and writes it
to a Paimon table configured with the Lance file format.

Usage:
    python scripts/write_data.py --config config/pipeline_config.yaml
    python scripts/write_data.py --config config/pipeline_config.yaml --csv data/input.csv
    python scripts/write_data.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.catalog.catalog_setup import create_catalog, setup_database_and_table
from src.schema.lance_schema import build_lance_schema
from src.writers.batch_writer import LanceBatchWriter
from src.config_loader import PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default="config/pipeline_config.yaml",
        help="Path to YAML pipeline configuration",
    )
    parser.add_argument(
        "--csv",
        default=None,
        help="Path to a CSV file to ingest. If omitted, sample data is used.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Number of rows per write batch when reading from CSV (default: 1000)",
    )
    args = parser.parse_args()

    config = PipelineConfig.from_yaml(args.config)

    catalog = create_catalog(config.catalog)
    schema = build_lance_schema(
        columns=config.columns,
        primary_keys=config.primary_keys,
        bucket_count=config.bucket_count,
    )
    table = setup_database_and_table(
        catalog=catalog,
        database=config.table_database,
        table_name=config.table_name,
        schema=schema,
    )

    with LanceBatchWriter(table) as writer:
        if args.csv:
            logger.info("Reading data from CSV: %s", args.csv)
            for chunk in pd.read_csv(args.csv, chunksize=args.batch_size):
                writer.write_pandas(chunk)
        else:
            logger.info("Using built-in sample data")
            sample = pd.DataFrame({
                "id": [1, 2, 3, 4, 5, 6, 7, 8],
                "name": ["Alice", "Bob", "Charlie", "David", "Eve", "Frank", "Grace", "Henry"],
                "value": [10.5, 20.3, 30.7, 40.1, 50.9, 60.2, 70.4, 80.6],
                "category": ["A", "B", "A", "B", "A", "B", "A", "B"],
            })
            writer.write_pandas(sample)

        writer.commit()
    logger.info("Write completed successfully!")


if __name__ == "__main__":
    main()
