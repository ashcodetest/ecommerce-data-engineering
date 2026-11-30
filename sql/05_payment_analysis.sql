
-- 05_payment_analysis.sql
-- Analyze payment performance and payment methods

SELECT
    payment_method,
    payment_status,
    COUNT(payment_id) AS total_payments,
    ROUND(SUM(payment_amount), 2) AS total_payment_amount,
    ROUND(AVG(payment_amount), 2) AS average_payment_amount
FROM fact_payments
GROUP BY
    payment_method,
    payment_status
ORDER BY
    total_payment_amount DESC;
