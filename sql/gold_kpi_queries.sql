-- 1. Revenue in the last 30 days of data compared with the 30 days before
WITH latest AS (
    SELECT MAX(order_date) AS last_date FROM gold_daily_sales
),
periods AS (
    SELECT
        SUM(CASE WHEN order_date > last_date - INTERVAL 30 DAYS THEN revenue END) AS last_30_days,
        SUM(CASE WHEN order_date <= last_date - INTERVAL 30 DAYS THEN revenue END) AS previous_30_days
    FROM gold_daily_sales
    CROSS JOIN latest
    WHERE order_date > last_date - INTERVAL 60 DAYS
)
SELECT
    last_30_days,
    previous_30_days,
    ROUND((last_30_days - previous_30_days) / previous_30_days * 100, 2) AS growth_pct
FROM periods;

-- 2. Monthly revenue trend, last 12 months
SELECT month, orders, revenue, mom_growth_pct, cumulative_revenue
FROM gold_monthly_revenue
ORDER BY month DESC
LIMIT 12;

-- 3. Top 10 products by revenue
SELECT revenue_rank, product_name, category, units_sold, revenue, revenue_share_pct
FROM gold_product_performance
ORDER BY revenue_rank
LIMIT 10;

-- 4. Customers and revenue per value segment
SELECT
    value_segment,
    COUNT(*) AS customers,
    ROUND(AVG(customer_lifetime_value), 2) AS avg_lifetime_value,
    ROUND(SUM(customer_lifetime_value) / SUM(SUM(customer_lifetime_value)) OVER () * 100, 1)
        AS revenue_share_pct
FROM gold_customer_lifetime_value
GROUP BY value_segment
ORDER BY avg_lifetime_value DESC;

-- 5. Top 20 customers by lifetime value
SELECT
    customer_id,
    customer_name,
    country,
    completed_orders,
    customer_lifetime_value,
    DATEDIFF(last_order_date, first_order_date) AS days_between_first_and_last_order
FROM gold_customer_lifetime_value
ORDER BY customer_lifetime_value DESC
LIMIT 20;

-- 6. Return rate by category
SELECT category, delivered_orders, returned_orders, return_rate_pct, returned_amount
FROM gold_returns_analysis
ORDER BY return_rate_pct DESC;

-- 7. Orders, revenue and average order value by channel
SELECT
    channel,
    orders,
    revenue,
    avg_order_value,
    ROUND(revenue / SUM(revenue) OVER () * 100, 1) AS revenue_share_pct
FROM gold_channel_performance
ORDER BY revenue DESC;

-- 8. Revenue by country
SELECT
    country,
    COUNT(*) AS customers,
    SUM(completed_orders) AS orders,
    SUM(customer_lifetime_value) AS revenue
FROM gold_customer_lifetime_value
GROUP BY country
ORDER BY revenue DESC;
