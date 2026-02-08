#!/usr/bin/env python3
"""
Query data from a Lance-format Paimon table.

Supports predicate pushdown filtering, column projection, and output to
Pandas, Arrow, or Ray format.

Usage:
    python scripts/query_data.py --config config/pipeline_config.yaml
    python scripts/query_data.py --config config/pipeline_config.yaml --filter "value>30"
    python scripts/query_data.py --config config/pipeline_config.yaml --columns id name value
    python scripts/query_data.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.catalog.catalog_setup import create_catalog, setup_database_and_table
from src.schema.lance_schema import build_lance_schema
from src.readers.table_reader import LanceTableReader
from src.config_loader import PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

# Mapping of symbolic operators to PredicateBuilder method names
_OP_MAP = {
    ">": "greater_than",
    ">=": "greater_or_equal",
    "<": "less_than",
    "<=": "less_or_equal",
    "=": "equal",
    "==": "equal",
    "!=": "not_equal",
}


def parse_filter(expr: str) -> tuple:
    """Parse a simple filter expression like 'value>30' into (field, op, literal).

    Returns:
        Tuple of (field_name, operator_method, literal_value).
    """
    for sym, method in sorted(_OP_MAP.items(), key=lambda x: -len(x[0])):
        if sym in expr:
            field, _, literal = expr.partition(sym)
            field = field.strip()
            literal = literal.strip()
            # Try numeric conversion
            try:
                literal = float(literal)
                if literal == int(literal):
                    literal = int(literal)
            except ValueError:
                pass
            return field, method, literal
    raise ValueError(
        f"Cannot parse filter expression: '{expr}'. "
        f"Use format: field>value (operators: {', '.join(_OP_MAP.keys())})"
    )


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
        "--filter",
        default=None,
        dest="filter_expr",
        help="Filter expression, e.g. 'value>30' or 'category=A'",
    )
    parser.add_argument(
        "--columns",
        nargs="+",
        default=None,
        help="Column names to project (e.g. --columns id name value)",
    )
    parser.add_argument(
        "--format",
        choices=["pandas", "arrow"],
        default="pandas",
        help="Output format (default: pandas)",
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

    reader = LanceTableReader(table)

    filter_field, filter_op, filter_value = None, None, None
    if args.filter_expr:
        filter_field, filter_op, filter_value = parse_filter(args.filter_expr)
        logger.info("Filter: %s %s %s", filter_field, filter_op, filter_value)

    projection = args.columns
    if projection:
        logger.info("Projection: %s", projection)

    if args.format == "pandas":
        result = reader.to_pandas(
            filter_field=filter_field,
            filter_op=filter_op,
            filter_value=filter_value,
            projection=projection,
        )
        print(result.to_string(index=False))
    else:
        result = reader.to_arrow(
            filter_field=filter_field,
            filter_op=filter_op,
            filter_value=filter_value,
            projection=projection,
        )
        if result is not None:
            print(result.to_pandas().to_string(index=False))
        else:
            print("No rows matched the query.")


if __name__ == "__main__":
    main()
