
-- 02_monthly_sales.sql
-- Analyze monthly sales performance

SELECT
    YEAR(order_date) AS sales_year,
    MONTH(order_date) AS sales_month,
    DATE_FORMAT(order_date, 'MMMM') AS month_name,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(sales_amount), 2) AS monthly_revenue
FROM fact_sales
GROUP BY
    YEAR(order_date),
    MONTH(order_date),
    DATE_FORMAT(order_date, 'MMMM')
ORDER BY
    sales_year,
    sales_month;
