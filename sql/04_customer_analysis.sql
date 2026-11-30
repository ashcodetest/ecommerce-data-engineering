
-- 04_customer_analysis.sql
-- Analyze customer purchasing behavior

SELECT
    c.customer_id,
    c.customer_name,
    c.last_name,
    c.city,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.quantity) AS total_units_purchased,
    ROUND(SUM(f.sales_amount), 2) AS total_spent,
    ROUND(AVG(f.sales_amount), 2) AS avg_order_item_value
FROM fact_sales f
JOIN dim_customer c
    ON f.customer_id = c.customer_id
GROUP BY
    c.customer_id,
    c.customer_name,
    c.last_name,
    c.city
ORDER BY
    total_spent DESC;
