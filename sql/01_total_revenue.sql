
-- 01_total_revenue.sql
-- Calculate overall sales revenue and order metrics

SELECT
    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(order_item_id) AS total_order_items,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(sales_amount), 2) AS total_revenue,
    ROUND(AVG(sales_amount), 2) AS avg_order_item_value
FROM fact_sales;
