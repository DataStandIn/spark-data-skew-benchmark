-- The skew profile of a parent-child relationship: one aggregate query that
-- returns one row of totals and no customer data. Replace customers / orders
-- with your own parent and child tables.
--
-- The two numbers that describe the skew are top_1pct_share (the share of
-- children owned by the top 1 % of parents) and max_orders (the largest number
-- of children of one parent).
--
-- PostgreSQL syntax; DuckDB runs it unchanged. On engines without FILTER, use
-- sum(CASE WHEN ... THEN orders END).
WITH per_customer AS (
    SELECT c.id, count(o.id) AS orders
    FROM customers c LEFT JOIN orders o ON o.customer_id = c.id
    GROUP BY c.id
), ranked AS (
    SELECT orders,
           row_number() OVER (ORDER BY orders DESC) AS rank,
           count(*) OVER () AS customers
    FROM per_customer
)
SELECT
    max(customers)                                      AS customers,
    sum(orders)                                         AS orders,
    round(avg(orders), 1)                               AS mean_orders,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY orders) AS median_orders,
    max(orders)                                         AS max_orders,
    round(sum(orders) FILTER (WHERE rank <= ceil(customers / 100.0))
          / sum(orders)::numeric, 3)                    AS top_1pct_share
FROM ranked;
