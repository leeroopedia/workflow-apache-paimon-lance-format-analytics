"""
Catalog initialization and table setup for Paimon Lance analytics.

Handles creation of filesystem or REST catalogs and configures databases
and tables with the Lance file format.
"""

import logging
from typing import Any, Dict, Optional

from pypaimon import CatalogFactory, Schema

logger = logging.getLogger(__name__)


def create_catalog(catalog_config: Dict[str, Any]) -> Any:
    """Create a Paimon catalog from configuration.

    Args:
        catalog_config: Dictionary with catalog settings. Required keys:
            - metastore: "filesystem" or "rest"
            - warehouse: Path to warehouse directory
            For REST catalogs, also provide:
            - uri: REST server URL
            - token_provider: Auth provider type (e.g. "bear")
            - token: Authentication token

    Returns:
        Catalog instance (FileSystemCatalog or RESTCatalog).

    Raises:
        ValueError: If required configuration keys are missing.
    """
    metastore = catalog_config.get("metastore")
    if not metastore:
        raise ValueError("catalog_config must include 'metastore' key")

    options: Dict[str, str] = {
        "metastore": metastore,
        "warehouse": catalog_config["warehouse"],
    }

    if metastore == "rest":
        for key in ("uri", "token_provider", "token"):
            if key not in catalog_config:
                raise ValueError(f"REST catalog requires '{key}' in config")
        options["uri"] = catalog_config["uri"]
        options["token.provider"] = catalog_config["token_provider"]
        options["token"] = catalog_config["token"]

    logger.info("Creating %s catalog at warehouse: %s", metastore, options["warehouse"])
    catalog = CatalogFactory.create(options)
    return catalog


def setup_database_and_table(
    catalog: Any,
    database: str,
    table_name: str,
    schema: Schema,
    ignore_if_exists: bool = True,
) -> Any:
    """Create a database and table in the catalog, then return the table reference.

    Args:
        catalog: Paimon Catalog instance.
        database: Database name to create.
        table_name: Table name (without database prefix).
        schema: Paimon Schema with Lance format options.
        ignore_if_exists: If True, skip creation when the database/table already exists.

    Returns:
        Table reference (FileStoreTable).
    """
    identifier = f"{database}.{table_name}"

    logger.info("Creating database: %s", database)
    catalog.create_database(database, ignore_if_exists)

    logger.info("Creating table: %s", identifier)
    catalog.create_table(identifier, schema, ignore_if_exists)

    table = catalog.get_table(identifier)
    logger.info("Table ready at path: %s", table.table_path)
    return table
