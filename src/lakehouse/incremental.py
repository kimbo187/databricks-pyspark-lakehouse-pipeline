"""Incremental load: process new batches of changes with Delta ``MERGE``.

Each batch is a folder named by date, such as ``incremental/2026-06-01``, with CSV files for
the tables that changed. A batch can hold new rows and new versions of existing rows, for
example an order that went from shipped to completed.

A batch is marked as loaded only when all layers are done. If a run fails halfway, the next
run loads the same batch again, and the result is the same as if it had worked the first time.
"""

import logging
import re
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.bronze import SOURCE_COLUMNS, load_source
from lakehouse.gold import run_gold
from lakehouse.silver import REQUIRED, SilverResult, build_silver
from lakehouse.storage import BATCH_ID, Lakehouse, with_batch_id

logger = logging.getLogger(__name__)

BATCH_NAME = re.compile(r"\d{4}-\d{2}-\d{2}")


def find_batches(folder: str) -> list[str]:
    """Return the batch folders in date order."""
    root = Path(folder)
    if not root.exists():
        return []
    return sorted(p.name for p in root.iterdir() if p.is_dir() and BATCH_NAME.fullmatch(p.name))


def loaded_batches(lake: Lakehouse) -> set[str]:
    if not lake.exists("control", "batches"):
        return set()
    return {row[BATCH_ID] for row in lake.read("control", "batches").select(BATCH_ID).collect()}


def mark_as_loaded(lake: Lakehouse, batch_id: str) -> None:
    row = with_batch_id(
        lake.spark.range(1).select(F.current_timestamp().alias("loaded_at")), batch_id
    )
    if lake.exists("control", "batches"):
        lake.replace_batch(row, "control", "batches", batch_id)
    else:
        lake.replace(row, "control", "batches")


def load_batch(lake: Lakehouse, folder: str, batch_id: str) -> dict[str, SilverResult]:
    """Load one batch into Bronze and merge it into Silver."""
    changed = [t for t in SOURCE_COLUMNS if (Path(folder) / f"{t}.csv").exists()]
    for table in changed:
        lake.replace_batch(load_source(lake, table, folder, batch_id), "bronze", table, batch_id)

    def source(table: str) -> DataFrame | None:
        if table not in changed:
            return None
        return lake.read("bronze", table).filter(F.col(BATCH_ID) == batch_id)

    def publish(table: str, valid: DataFrame, rejected: DataFrame) -> None:
        lake.merge(with_batch_id(valid, batch_id), "silver", table, key=REQUIRED[table][0])
        lake.replace_batch(with_batch_id(rejected, batch_id), "quarantine", table, batch_id)

    return build_silver(source, lambda table: lake.read("silver", table), publish)


def run_incremental(lake: Lakehouse) -> dict[str, dict[str, SilverResult]]:
    """Load all batches that have not been loaded. Returns the results per batch."""
    if lake.file_format != "delta":
        raise ValueError("Incremental loads need the delta format")

    folder = f"{lake.raw}/incremental"
    done = loaded_batches(lake)
    new = [batch for batch in find_batches(folder) if batch not in done]
    if not new:
        logger.info("No new batches")
        return {}

    results = {batch: load_batch(lake, f"{folder}/{batch}", batch) for batch in new}
    run_gold(lake)
    for batch in new:
        mark_as_loaded(lake, batch)
    return results
