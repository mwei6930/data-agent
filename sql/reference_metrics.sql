-- Final-snapshot delivered merchandise amount; freight is excluded.
SELECT CAST(COALESCE(SUM(i.price), 0) AS DECIMAL(18, 2)) AS merchandise_amount
FROM order_items i
JOIN orders o ON i.order_id = o.order_id
WHERE o.order_status = 'delivered';

-- Count orders, not joined item rows.
SELECT COUNT(DISTINCT o.order_id) AS order_count
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
WHERE o.order_status = 'delivered';

SELECT CAST(SUM(i.price) / NULLIF(COUNT(DISTINCT o.order_id), 0) AS DECIMAL(18, 2)) AS average_order_value
FROM orders o
JOIN order_items i ON i.order_id = o.order_id
WHERE o.order_status = 'delivered';

-- Recompute distinct counts from facts when rolling across categories.
SELECT customer_state, SUM(price) AS merchandise_amount, COUNT(DISTINCT order_id) AS order_count
FROM fact_order_items
WHERE order_status = 'delivered'
GROUP BY customer_state
ORDER BY merchandise_amount DESC;
