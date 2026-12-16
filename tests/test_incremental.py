"""Tests of the incremental load. Everything that uses ``MERGE`` needs Delta Lake."""

import csv
import shutil

import pytest
from pyspark.sql import functions as F

from lakehouse import incremental
from lakehouse.bronze import SOURCE_COLUMNS
from lakehouse.incremental import find_batches, run_incremental
from lakehouse.pipeline import run, run_full
from lakehouse.storage import Lakehouse


def write_batch(raw, batch_id: str, **tables) -> None:
    folder = raw / "incremental" / batch_id
    folder.mkdir(parents=True, exist_ok=True)
    for table, rows in tables.items():
        with open(folder / f"{table}.csv", "w", newline="") as file:
            csv.writer(file).writerows([SOURCE_COLUMNS[table], *rows])


def test_batches_are_found_in_date_order(tmp_path):
    for name in ("2026-08-01", "2026-07-01", "notes"):
        (tmp_path / name).mkdir()
    assert find_batches(str(tmp_path)) == ["2026-07-01", "2026-08-01"]
    assert find_batches(str(tmp_path / "missing")) == []


def test_incremental_needs_delta(spark, tmp_path):
    with pytest.raises(ValueError, match="delta"):
        run_incremental(Lakehouse(spark, raw=str(tmp_path), path=str(tmp_path)))


@pytest.fixture
def lake(request, spark, tmp_path):
    """A small lakehouse with one shipped order, stored as files unless a test asks for a catalog."""
    raw = tmp_path / "raw"
    raw.mkdir()
    rows = {
        "customers": [["1", "Alva", "alva@example.com", "Oslo", "Norway", "2024-01-01"]],
        "products": [["1", "Mouse", "Audio", "100"]],
        "orders": [
            ["1", "1", "2024-01-01", "shipped", "web"],
            ["2", "1", "2024-01-02", "completed", "web"],
        ],
        "order_items": [["1", "1", "1", "1", "100", "0"], ["2", "2", "1", "2", "100", "0"]],
    }
    for table, lines in rows.items():
        with open(raw / f"{table}.csv", "w", newline="") as file:
            csv.writer(file).writerows([SOURCE_COLUMNS[table], *lines])

    if getattr(request, "param", "path") == "path":
        result = Lakehouse(spark, str(raw), path=str(tmp_path / "lake"), file_format="delta")
        run_full(result)
        yield raw, result
    else:
        schema = "spark_catalog.lakehouse_test"
        spark.sql(f"CREATE SCHEMA {schema} LOCATION '{tmp_path / 'warehouse'}'")
        result = Lakehouse(spark, str(raw), schema=schema, file_format="delta")
        run_full(result)
        yield raw, result
        spark.sql(f"DROP SCHEMA {schema} CASCADE")


def revenue(lake) -> float:
    return float(lake.read("gold", "channel_performance").agg(F.sum("revenue")).first()[0])


@pytest.mark.delta
@pytest.mark.parametrize("lake", ["path", "catalog"], indirect=True)
def test_batch_updates_existing_orders_and_adds_new_ones(lake):
    raw, lake = lake
    assert revenue(lake) == 200
    write_batch(
        raw,
        "2024-02-01",
        orders=[
            ["1", "1", "2024-01-01", "completed", "web"],
            ["3", "1", "2024-01-20", "completed", "store"],
        ],
        order_items=[["3", "3", "1", "1", "50", "0"]],
    )
    result = run_incremental(lake)["2024-02-01"]
    assert (result["orders"].valid, result["order_items"].valid) == (2, 1)
    assert "customers" not in result
    assert lake.read("silver", "orders").count() == 3
    assert revenue(lake) == 350


@pytest.mark.delta
def test_a_loaded_batch_is_not_loaded_again(lake):
    raw, lake = lake
    write_batch(raw, "2024-02-01", orders=[["1", "1", "2024-01-01", "completed", "web"]])
    assert list(run_incremental(lake)) == ["2024-02-01"]
    assert run_incremental(lake) == {}


@pytest.mark.delta
@pytest.mark.parametrize("lake", ["path", "catalog"], indirect=True)
def test_a_failed_batch_can_be_loaded_again(lake, monkeypatch):
    raw, lake = lake
    write_batch(
        raw,
        "2024-02-01",
        orders=[
            ["1", "1", "2024-01-01", "completed", "web"],
            ["9", "99", "2024-01-01", "completed", "web"],
        ],
    )
    with monkeypatch.context() as patch:
        patch.setattr(incremental, "run_gold", lambda lake: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            run_incremental(lake)

    run_incremental(lake)
    assert revenue(lake) == 300
    batch = F.col("_batch_id") == "2024-02-01"
    assert lake.read("bronze", "orders").filter(batch).count() == 2
    rejected = lake.read("quarantine", "orders").filter(batch).collect()
    assert [r["_reject_reason"] for r in rejected] == ["unknown_customer"]


@pytest.mark.delta
def test_an_older_batch_does_not_overwrite_newer_data(lake):
    raw, lake = lake
    write_batch(raw, "2024-03-01", orders=[["1", "1", "2024-01-01", "returned", "web"]])
    run_incremental(lake)
    write_batch(raw, "2024-02-01", orders=[["1", "1", "2024-01-01", "completed", "web"]])
    run_incremental(lake)
    order = lake.read("silver", "orders").filter("order_id = 1").first()
    assert (order.status, order["_batch_id"]) == ("returned", "2024-03-01")


@pytest.mark.delta
def test_sample_batches_load_on_top_of_the_full_load(spark, raw_folder, tmp_path, capsys):
    raw = tmp_path / "raw"
    shutil.copytree(raw_folder, raw)
    lake = Lakehouse(spark, str(raw), path=str(tmp_path / "lake"), file_format="delta")
    run(lake, incremental=True)
    output = capsys.readouterr().out
    assert all(title in output for title in ("Full load", "Batch 2026-07-01", "Batch 2026-08-01"))
    last_month = lake.read("gold", "monthly_revenue").agg(F.max("month")).first()[0]
    assert last_month.isoformat() == "2026-07-01"
    run(lake, incremental=True)
    assert "No new batches" in capsys.readouterr().out
