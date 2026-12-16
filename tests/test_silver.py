from datetime import date
from decimal import Decimal

import pytest

from lakehouse.silver import clean_customers, clean_order_items, clean_orders, clean_products

CUSTOMER = "customer_id customer_name email city country signup_date"
PRODUCT = "product_id product_name category list_price"
ORDER = "order_id customer_id order_date status channel"
ITEM = "order_item_id order_id product_id quantity unit_price discount"


def reasons(rejected) -> list[str]:
    return [r["_reject_reason"] for r in rejected.collect()]


def test_customers_are_typed_and_normalised(text_df):
    valid, rejected = clean_customers(
        text_df(CUSTOMER, (" 1 ", " Alice ", " ALICE@Example.com", "Oslo", "Norway", "2024-01-31"))
    )
    row = valid.first()
    assert (row.customer_id, row.customer_name, row.email) == (1, "Alice", "alice@example.com")
    assert row.signup_date == date(2024, 1, 31)
    assert rejected.isEmpty()


@pytest.mark.parametrize("email", [None, "", "  "])
def test_customer_without_email_is_kept(text_df, email):
    """Dropping the customer would leave their orders without a name in Gold."""
    valid, _ = clean_customers(
        text_df(CUSTOMER, ("1", "Bo", email, "Oslo", "Norway", "2024-01-01"))
    )
    assert valid.first().email is None


def test_customer_duplicates_and_missing_id(text_df):
    alice = ("1", "Alice", "a@example.com", "Oslo", "Norway", "2024-01-01")
    valid, rejected = clean_customers(text_df(CUSTOMER, alice, alice, (None, *alice[1:])))
    assert valid.count() == 1
    assert reasons(rejected) == ["missing_customer_id"]


@pytest.mark.parametrize("price", ["0", "-50", "abc", None])
def test_product_with_invalid_price_is_rejected(text_df, price):
    valid, rejected = clean_products(text_df(PRODUCT, ("1", "Mouse", "Audio", price)))
    assert valid.isEmpty()
    assert reasons(rejected) == ["invalid_list_price"]


@pytest.mark.parametrize(
    ("order", "reason"),
    [
        ((None, "1", "2024-01-01", "completed", "web"), "missing_order_id"),
        (("1", None, "2024-01-01", "completed", "web"), "missing_customer_id"),
        (("1", "1", None, "completed", "web"), "invalid_order_date"),
        (("1", "1", "2024-02-31", "completed", "web"), "invalid_order_date"),
        (("1", "1", "2024-01-01", "lost", "web"), "invalid_status"),
        (("1", "1", "2024-01-01", "completed", "fax"), "invalid_channel"),
        (("1", "99", "2024-01-01", "completed", "web"), "unknown_customer"),
    ],
)
def test_invalid_orders_are_quarantined_with_a_reason(spark, text_df, order, reason):
    customers = spark.createDataFrame([(1,)], "customer_id int")
    valid, rejected = clean_orders(text_df(ORDER, order), customers)
    assert valid.isEmpty()
    assert reasons(rejected) == [reason]


def test_order_status_and_channel_are_normalised(spark, text_df):
    customers = spark.createDataFrame([(1,)], "customer_id int")
    valid, _ = clean_orders(
        text_df(ORDER, ("1", "1", "2024-01-01", " Returned", "WEB ")), customers
    )
    assert (valid.first().status, valid.first().channel) == ("returned", "web")


@pytest.mark.parametrize(
    ("item", "reason"),
    [
        (("1", "10", "100", "2", "9.90", "0.1"), None),
        (("1", None, "100", "2", "9.90", "0.1"), "missing_order_id"),
        (("1", "10", "100", "0", "9.90", "0.1"), "invalid_quantity"),
        (("1", "10", "100", "2", "0", "0.1"), "invalid_unit_price"),
        (("1", "10", "100", "2", "9.90", "1.5"), "invalid_discount"),
        (("1", "10", "999", "2", "9.90", "0.1"), "unknown_product"),
        (("1", "999", "100", "2", "9.90", "0.1"), "order_not_in_silver"),
    ],
)
def test_order_items(spark, text_df, item, reason):
    orders = spark.createDataFrame([(10,)], "order_id int")
    products = spark.createDataFrame([(100,)], "product_id int")
    valid, rejected = clean_order_items(text_df(ITEM, item), orders, products)
    if reason is None:
        assert valid.first().unit_price == Decimal("9.90")
        assert rejected.isEmpty()
    else:
        assert valid.isEmpty()
        assert reasons(rejected) == [reason]
