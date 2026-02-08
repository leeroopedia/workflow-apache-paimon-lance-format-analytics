# Apache Paimon Lance Format Analytics

> Optimized analytical queries on Paimon tables using the Lance columnar file format, with predicate pushdown, column projection, and distributed processing via Ray.

## Overview

### What is this?

This workflow creates Apache Paimon tables backed by the [Lance](https://lancedb.github.io/lance/) columnar file format and runs analytical queries on them. It combines Paimon's transactional storage (snapshots, atomic commits) with Lance's high-performance columnar reads, and optionally distributes computation across a Ray cluster.

### Why use this?

Analytical workloads on wide tables often read only a few columns and filter on value ranges. Traditional row-oriented formats read entire rows, wasting I/O. Lance's columnar layout reads only the columns you need and evaluates predicates at the file level, reducing both I/O and memory usage. This workflow packages that pattern into a ready-to-run pipeline with:

- **Predicate pushdown** — filters are pushed into the Lance reader so unmatched data is never loaded.
- **Column projection** — only requested columns are read from storage.
- **Multi-format output** — results as Pandas DataFrames, PyArrow Tables, or distributed Ray Datasets.
- **Atomic writes** — multiple batches are committed as a single snapshot.

### When to use this?

Use this workflow when:

- Your tables have many columns but queries access only a subset.
- You need fast range scans or equality filters on large datasets.
- You want to integrate Paimon table reads into ML pipelines or distributed analytics.
- You need transactional guarantees (snapshots, atomic commits) with columnar read performance.

**Example use cases:**

- Feature store analytics — read specific feature columns with value-range filters
- Exploratory data analysis — interactively query subsets of a wide table
- ML data preparation — feed filtered, projected data into Ray-based training pipelines

---

## Quick Start

### Prerequisites

- Python 3.10+
- pip

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-paimon-lance-format-analytics.git
cd workflow-apache-paimon-lance-format-analytics
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full 6-step pipeline with sample data
python scripts/run_pipeline.py --config config/pipeline_config.yaml

# Run without Ray (steps 1-5 only)
python scripts/run_pipeline.py --config config/pipeline_config.yaml --skip-ray
```

---

## Project Structure

```
workflow-apache-paimon-lance-format-analytics/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml        # Pipeline settings (catalog, schema, filters, Ray)
├── src/
│   ├── __init__.py
│   ├── config_loader.py            # YAML config parser
│   ├── catalog/
│   │   ├── __init__.py
│   │   └── catalog_setup.py        # Catalog creation, database/table setup
│   ├── schema/
│   │   ├── __init__.py
│   │   └── lance_schema.py         # Lance-format schema builder
│   ├── writers/
│   │   ├── __init__.py
│   │   └── batch_writer.py         # Multi-batch writer with atomic commit
│   ├── readers/
│   │   ├── __init__.py
│   │   └── table_reader.py         # Reader with predicate pushdown & projection
│   └── analytics/
│       ├── __init__.py
│       └── ray_analytics.py        # Distributed analytics via Ray
├── scripts/
│   ├── run_pipeline.py             # Full pipeline (all 6 steps)
│   ├── write_data.py               # Write data from CSV or sample
│   ├── query_data.py               # Query with filters and projections
│   └── ray_analytics.py            # Ray-based distributed analytics
└── tests/
    ├── __init__.py
    ├── test_config.py              # Config loader tests
    └── test_schema.py              # Schema builder tests
```

**Why this structure?** The workflow follows a data analytics pipeline pattern. Each stage of the pipeline (catalog setup, schema definition, writing, reading, analytics) is in its own module under `src/`, matching the six execution steps. Scripts in `scripts/` provide entry points that compose these modules. This separation lets you use individual components independently or run the full pipeline end-to-end.

---

## Configuration

All pipeline settings are in `config/pipeline_config.yaml`.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `catalog.metastore` | Catalog type: `filesystem` or `rest` | `filesystem` |
| `catalog.warehouse` | Path to warehouse storage directory | `/tmp/paimon_lance_warehouse` |
| `table.database` | Database name | `analytics_db` |
| `table.name` | Table name | `lance_analytics` |
| `table.bucket_count` | Number of write buckets (Lance file parallelism) | `2` |
| `table.primary_keys` | Primary key columns for merge-on-read | `[id]` |
| `schema.columns` | Column definitions (name + type) | See config file |
| `read.filter` | Predicate pushdown filter (field, operator, literal) | `value > 30.0` |
| `read.projection` | Columns to project | `[id, name, value]` |
| `ray.num_cpus` | CPUs for local Ray cluster | `4` |
| `ray.groupby_column` | Column for groupby aggregation | `category` |
| `ray.aggregation_column` | Column to aggregate | `value` |
| `ray.aggregation_function` | Aggregation function (sum, mean, min, max, count) | `sum` |

### REST Catalog Configuration

To use a REST catalog instead of filesystem, update the catalog section:

```yaml
catalog:
  metastore: "rest"
  warehouse: "warehouse"
  uri: "http://localhost:8080"
  token_provider: "bear"
  token: "your-token-here"
```

---

## Detailed Usage

### Step-by-Step Guide

The pipeline executes six steps, matching the Apache Paimon Lance format workflow:

**Step 1 — Catalog and Lance Table Creation:** Creates a Paimon catalog (filesystem or REST) and defines a table with the Lance file format option enabled. Primary keys and bucket counts are configured from the YAML config.

**Step 2 — Multi-batch Data Writing:** Writes one or more data batches (Pandas DataFrames or PyArrow Tables) to the table, then atomically commits all batches as a single snapshot.

**Step 3 — Multi-format Reading:** Reads the committed data in three formats — Pandas DataFrame (for interactive analysis), PyArrow Table (for zero-copy processing), and Ray Dataset (for distributed computation).

**Step 4 — Predicate Pushdown:** Applies a filter predicate (e.g., `value > 30`) that is pushed down to the Lance file reader, skipping data pages that don't match.

**Step 5 — Column Projection:** Selects a subset of columns (e.g., `id, name, value`), reading only those columns from Lance files to reduce I/O.

**Step 6 — Distributed Analytics with Ray:** Converts the table to a Ray Dataset and runs filter, map, and groupby aggregation operations in parallel.

### Individual Scripts

**Write data from CSV:**
```bash
python scripts/write_data.py --config config/pipeline_config.yaml --csv data/input.csv --batch-size 5000
```

**Query with filter and projection:**
```bash
python scripts/query_data.py --config config/pipeline_config.yaml --filter "value>30" --columns id name value
```

**Run Ray analytics with custom aggregation:**
```bash
python scripts/ray_analytics.py --config config/pipeline_config.yaml --groupby category --agg value --agg-fn mean
```

### Advanced Options

| Script | Flag | Description |
|--------|------|-------------|
| `run_pipeline.py` | `--skip-ray` | Skip Ray-dependent steps (3b, 6) |
| `write_data.py` | `--csv <path>` | Ingest from CSV instead of sample data |
| `write_data.py` | `--batch-size N` | Rows per write batch (default: 1000) |
| `query_data.py` | `--filter "field>value"` | Predicate expression |
| `query_data.py` | `--columns col1 col2` | Column projection |
| `query_data.py` | `--format arrow` | Output as Arrow instead of Pandas |
| `ray_analytics.py` | `--num-cpus N` | Override Ray CPU count |
| `ray_analytics.py` | `--agg-fn mean` | Aggregation function |

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/
```

### Code Style

The codebase uses type hints throughout and follows standard Python conventions. All modules include docstrings with Args/Returns documentation.

---

## References

- [Apache Paimon](https://paimon.apache.org/) — Streaming data lake platform
- [Apache Paimon Python SDK](https://github.com/apache/paimon) — Python bindings for Paimon
- [Lance Format](https://lancedb.github.io/lance/) — Modern columnar data format
- [Ray Data](https://docs.ray.io/en/latest/data/data.html) — Distributed data processing

---

## License

Apache License 2.0
