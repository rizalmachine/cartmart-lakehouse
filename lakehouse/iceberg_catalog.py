"""Local Apache Iceberg catalog factory: a real Iceberg catalog (SQLite-backed)
plus a real local-filesystem warehouse, zero AWS/Docker required. See
docs/adr/001: swapping this for an AWS Glue Catalog + an s3:// warehouse
location is a config change, not a rewrite of anything downstream.

Path note: pyiceberg's PyArrowFileIO on Windows only works reliably with the
`file://<windows-path-with-backslashes>` form used below, confirmed by direct
spike, NOT the POSIX `file:///C:/...` form `Path.as_uri()` produces, which
breaks pyiceberg's own writer. See docs/adr/005 for the full story (also why
DuckDB's iceberg_scan() can't read these tables directly on this platform).
"""
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError

from lakehouse import config


def get_catalog() -> SqlCatalog:
    config.ICEBERG_WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    catalog_db = config.ICEBERG_WAREHOUSE_DIR / "catalog.db"
    return SqlCatalog(
        "local",
        uri=f"sqlite:///{catalog_db}",
        warehouse=f"file://{config.ICEBERG_WAREHOUSE_DIR}",
    )


def ensure_namespace(catalog: SqlCatalog, namespace: str = "bronze"):
    if (namespace,) not in catalog.list_namespaces():
        catalog.create_namespace(namespace)


def table_exists(catalog: SqlCatalog, identifier: str) -> bool:
    try:
        catalog.load_table(identifier)
        return True
    except NoSuchTableError:
        return False
