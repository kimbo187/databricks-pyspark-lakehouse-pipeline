from datetime import date
from decimal import Decimal

import pytest

from lakehouse.gold import (
    build_channel_performance,
    build_customer_lifetime_value,
    build_daily_sales,
    build_monthly_revenue,
    build_product_performance,
    build_returns_analysis,
    build_sales_fact,
)


def test_sales_fact_amounts(spark):
    orders = spark.createDataFrame(
        [(1, 1, date(2024, 1, 1), "completed", "web")],
        "order_id int, customer_id int, order_date date, status string, channel string",
    )
    items = spark.createDataFrame(
        [(1, 1, 1, 3, Decimal("99.90"), Decimal("0.1500"))],
        "order_item_id int, order_id int, product_id int, quantity int, "
        "unit_price decimal(12,2), discount decimal(5,4)",
    )
    products = spark.createDataFrame(
        [(1, "Mouse", "Audio")], "product_id int, product_name string, category string"
    )
    customers = spark.createDataFrame(
        [(1, "Bo", "Oslo", "Norway")],
        "customer_id int, customer_name string, city string, country string",
    )
    row = build_sales_fact(orders, items, products, customers).first()
    assert row.gross_amount == Decimal("299.70")
    assert row.discount_amount == Decimal("44.96")
    assert row.net_amount == Decimal("254.74")


@pytest.mark.parametrize("build", [build_daily_sales, build_channel_performance])
def test_average_order_value_is_per_order_not_per_line(sales_fact, build):
    fact = sales_fact(
        {"order_id": 1, "net": 100},
        {"order_id": 1, "net": 200},
        {"order_id": 2, "net": 60},
        {"order_id": 3, "net": 999, "status": "cancelled"},
    )
    row = build(fact).first()
    assert (row.orders, row.revenue) == (2, Decimal("360.00"))
    assert row.avg_order_value == Decimal("180.00")


def test_monthly_growth_handles_a_month_without_sales(sales_fact):
    fact = sales_fact(
        {"order_id": 1, "net": 100, "order_date": date(2023, 12, 5)},
        {"order_id": 2, "net": 150, "order_date": date(2024, 1, 5)},
        {"order_id": 3, "net": 80, "order_date": date(2024, 3, 5)},
    )
    rows = build_monthly_revenue(fact).orderBy("month").collect()
    assert [r.month.isoformat()[:7] for r in rows] == ["2023-12", "2024-01", "2024-02", "2024-03"]
    assert [float(r.revenue) for r in rows] == [100, 150, 0, 80]
    assert [r.mom_growth_pct for r in rows] == [None, 50.0, -100.0, None]
    assert [float(r.cumulative_revenue) for r in rows] == [100, 250, 250, 330]


def test_product_ranking_and_share(sales_fact):
    fact = sales_fact(
        {"order_id": 1, "net": 75, "product_id": 1}, {"order_id": 2, "net": 25, "product_id": 2}
    )
    rows = build_product_performance(fact).orderBy("revenue_rank").collect()
    assert [(r.product_id, r.revenue_share_pct) for r in rows] == [(1, 75.0), (2, 25.0)]


def test_customer_segments(sales_fact):
    fact = sales_fact(*[{"order_id": i, "customer_id": i, "net": i * 100} for i in range(1, 11)])
    rows = build_customer_lifetime_value(fact).orderBy("customer_id").collect()
    segments = [r.value_segment for r in rows]
    assert segments == ["standard"] * 5 + ["medium_value"] * 2 + ["high_value"] * 3


def test_return_rate_only_counts_delivered_orders(sales_fact):
    fact = sales_fact(
        {"order_id": 1, "net": 100},
        {"order_id": 2, "net": 50, "status": "returned"},
        {"order_id": 3, "net": 10, "status": "cancelled"},
        {"order_id": 4, "net": 10, "status": "shipped"},
    )
    row = build_returns_analysis(fact).first()
    assert (row.delivered_orders, row.returned_orders) == (2, 1)
    assert row.return_rate_pct == 50.0
    assert (row.delivered_amount, row.returned_amount) == (Decimal("150.00"), Decimal("50.00"))
