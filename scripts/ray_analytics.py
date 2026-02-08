#!/usr/bin/env python3
"""
Run distributed analytics on a Lance-format Paimon table using Ray.

Reads the table into a Ray Dataset and performs filter, map, and groupby
aggregation operations, printing results to stdout.

Usage:
    python scripts/ray_analytics.py --config config/pipeline_config.yaml
    python scripts/ray_analytics.py --config config/pipeline_config.yaml --groupby category --agg value --agg-fn mean
    python scripts/ray_analytics.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.catalog.catalog_setup import create_catalog, setup_database_and_table
from src.schema.lance_schema import build_lance_schema
from src.readers.table_reader import LanceTableReader
from src.analytics.ray_analytics import RayAnalytics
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
        "--num-cpus",
        type=int,
        default=None,
        help="Number of CPUs for Ray (overrides config)",
    )
    parser.add_argument(
        "--groupby",
        default=None,
        help="Column to group by (overrides config)",
    )
    parser.add_argument(
        "--agg",
        default=None,
        help="Column to aggregate (overrides config)",
    )
    parser.add_argument(
        "--agg-fn",
        choices=["sum", "mean", "min", "max", "count"],
        default=None,
        help="Aggregation function (overrides config)",
    )
    args = parser.parse_args()

    config = PipelineConfig.from_yaml(args.config)

    import ray
    num_cpus = args.num_cpus or config.ray_num_cpus
    ray.init(ignore_reinit_error=True, num_cpus=num_cpus)
    logger.info("Ray initialized (num_cpus=%s)", num_cpus)

    try:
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

        reader = LanceTableReader(table)
        ray_dataset = reader.to_ray()

        analytics = RayAnalytics(ray_dataset)
        logger.info("Total rows: %d", analytics.count())

        sample = analytics.take(5)
        logger.info("Sample rows:\n%s", sample)

        # GroupBy aggregation
        groupby_col = args.groupby or config.ray_groupby_column
        agg_col = args.agg or config.ray_aggregation_column
        agg_fn = args.agg_fn or config.ray_aggregation_function

        if groupby_col and agg_col:
            grouped = analytics.groupby_aggregate(groupby_col, agg_col, agg_fn)
            result = grouped.to_pandas()
            print(f"\nGroupBy {groupby_col}.{agg_fn}({agg_col}):")
            print(result.to_string(index=False))
        else:
            logger.info("No groupby configured; printing full dataset")
            print(analytics.to_pandas().to_string(index=False))

    finally:
        ray.shutdown()
        logger.info("Ray shut down")


if __name__ == "__main__":
    main()
