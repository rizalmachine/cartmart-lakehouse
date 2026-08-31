"""Single source of configuration. Same pattern as the sibling terrapath-migration
project: imported as `from lakehouse import config`, accessed as `config.ATTR` at
call time, so tests can monkeypatch paths and have it take effect everywhere.
"""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

ICEBERG_WAREHOUSE_DIR = BASE_DIR / os.environ.get("CARTMART_ICEBERG_WAREHOUSE", "data/iceberg_warehouse")
DUCKDB_PATH = BASE_DIR / os.environ.get("CARTMART_DUCKDB_PATH", "data/warehouse.duckdb")

SEED = int(os.environ.get("CARTMART_SEED", "42"))
SELLERS = int(os.environ.get("CARTMART_SELLERS", "400"))

ALLOWED_LATENESS_MINUTES = int(os.environ.get("CARTMART_ALLOWED_LATENESS_MINUTES", "30"))

EVENT_TYPES = ["page_view", "search", "add_to_cart", "checkout", "order_paid"]
# Funnel order matters for mart_daily_funnel -- each stage assumed to fall through from the previous.
FUNNEL_ORDER = ["page_view", "search", "add_to_cart", "checkout", "order_paid"]

SELLER_TIERS = ["bronze", "silver", "gold"]

SESSION_GAP_MINUTES = 30
