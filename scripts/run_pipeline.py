#!/usr/bin/env python3
"""
Run the full Lance Format Analytics pipeline.

Executes all six workflow steps end-to-end:
  1. Catalog and Lance table creation
  2. Multi-batch data writing
  3. Multi-format reading (Pandas, Arrow, Ray)
  4. Predicate pushdown on Lance files
  5. Column projection with Lance
  6. Distributed analytics with Ray

Usage:
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

# Ensure project root is on sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.catalog.catalog_setup import create_catalog, setup_database_and_table
from src.schema.lance_schema import build_lance_schema
from src.writers.batch_writer import LanceBatchWriter
from src.readers.table_reader import LanceTableReader
from src.analytics.ray_analytics import RayAnalytics
from src.config_loader import PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def generate_sample_data() -> list:
    """Generate sample DataFrames for demonstration.

    Returns:
        List of two Pandas DataFrames with sample analytics data.
    """
    batch1 = pd.DataFrame({
        "id": [1, 2, 3, 4, 5],
        "name": ["Alice", "Bob", "Charlie", "David", "Eve"],
        "value": [10.5, 20.3, 30.7, 40.1, 50.9],
        "category": ["A", "B", "A", "B", "A"],
    })
    batch2 = pd.DataFrame({
        "id": [6, 7, 8],
        "name": ["Frank", "Grace", "Henry"],
        "value": [60.2, 70.4, 80.6],
        "category": ["B", "A", "B"],
    })
    return [batch1, batch2]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default="config/pipeline_config.yaml",
        help="Path to YAML pipeline configuration (default: config/pipeline_config.yaml)",
    )
    parser.add_argument(
        "--skip-ray",
        action="store_true",
        help="Skip Ray-based steps (steps 3b and 6). Useful when Ray is not installed.",
    )
    args = parser.parse_args()

    config = PipelineConfig.from_yaml(args.config)

    # ── Step 1: Catalog and Lance Table Creation ─────────────────────────
    logger.info("=" * 60)
    logger.info("Step 1: Catalog and Lance Table Creation")
    logger.info("=" * 60)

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

    # ── Step 2: Multi-batch Data Writing ─────────────────────────────────
    logger.info("=" * 60)
    logger.info("Step 2: Multi-batch Data Writing")
    logger.info("=" * 60)

    batches = generate_sample_data()
    with LanceBatchWriter(table) as writer:
        writer.write_dataframes(batches)
        writer.commit()

    # ── Step 3: Multi-format Reading ─────────────────────────────────────
    logger.info("=" * 60)
    logger.info("Step 3: Multi-format Reading")
    logger.info("=" * 60)

    reader = LanceTableReader(table)

    pandas_result = reader.to_pandas()
    logger.info("Pandas DataFrame (%d rows):\n%s", len(pandas_result), pandas_result)

    arrow_result = reader.to_arrow()
    if arrow_result is not None:
        logger.info("Arrow Table: %d rows, %d columns", arrow_result.num_rows, arrow_result.num_columns)

    if not args.skip_ray:
        import ray
        ray.init(ignore_reinit_error=True, num_cpus=config.ray_num_cpus)
        ray_dataset = reader.to_ray()
        logger.info("Ray Dataset: %s (count=%d)", ray_dataset, ray_dataset.count())
    else:
        logger.info("Skipping Ray Dataset read (--skip-ray)")

    # ── Step 4: Predicate Pushdown on Lance Files ────────────────────────
    logger.info("=" * 60)
    logger.info("Step 4: Predicate Pushdown on Lance Files")
    logger.info("=" * 60)

    filter_cfg = config.filter_config
    if filter_cfg:
        filtered_df = reader.to_pandas(
            filter_field=filter_cfg["field"],
            filter_op=filter_cfg["operator"],
            filter_value=filter_cfg["literal"],
        )
        logger.info(
            "Filtered result (%s %s %s): %d rows\n%s",
            filter_cfg["field"],
            filter_cfg["operator"],
            filter_cfg["literal"],
            len(filtered_df),
            filtered_df,
        )
    else:
        logger.info("No filter configured; skipping predicate pushdown demo")

    # ── Step 5: Column Projection with Lance ─────────────────────────────
    logger.info("=" * 60)
    logger.info("Step 5: Column Projection with Lance")
    logger.info("=" * 60)

    projection = config.projection
    if projection:
        projected_df = reader.to_pandas(projection=projection)
        logger.info(
            "Projected result (%s): %d rows\n%s",
            projection,
            len(projected_df),
            projected_df,
        )
    else:
        logger.info("No projection configured; skipping column projection demo")

    # ── Step 6: Distributed Analytics with Ray ───────────────────────────
    logger.info("=" * 60)
    logger.info("Step 6: Distributed Analytics with Ray")
    logger.info("=" * 60)

    if not args.skip_ray:
        ray_dataset = reader.to_ray()
        analytics = RayAnalytics(ray_dataset)

        logger.info("Total rows: %d", analytics.count())
        logger.info("Sample rows: %s", analytics.take(3))

        # Filter
        filtered_analytics = analytics.filter_rows(lambda row: row["value"] > 30.0)
        logger.info("Rows with value > 30: %d", filtered_analytics.count())

        # Map
        def double_value(row: dict) -> dict:
            row["value"] = row["value"] * 2
            return row

        mapped_analytics = analytics.map_rows(double_value)
        logger.info("Mapped dataset (doubled values): %d rows", mapped_analytics.count())

        # GroupBy aggregation
        groupby_col = config.ray_groupby_column
        agg_col = config.ray_aggregation_column
        agg_fn = config.ray_aggregation_function
        if groupby_col and agg_col:
            grouped = analytics.groupby_aggregate(groupby_col, agg_col, agg_fn)
            grouped_df = grouped.to_pandas()
            logger.info(
                "GroupBy %s.%s(%s):\n%s",
                groupby_col, agg_fn, agg_col, grouped_df,
            )

        ray.shutdown()
    else:
        logger.info("Skipping Ray analytics (--skip-ray)")

    logger.info("=" * 60)
    logger.info("Pipeline completed successfully!")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
