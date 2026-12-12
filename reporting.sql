-- Run after registering the output gold table as daily_sales (see README).
SELECT order_date, region, sales_amount, orders, units_sold
FROM daily_sales
ORDER BY order_date, region;

SELECT region, SUM(sales_amount) AS total_sales,
       SUM(units_sold) AS units_sold
FROM daily_sales
GROUP BY region
ORDER BY total_sales DESC;

-- Validated data quality summary (one row per snapshot).
SELECT input_records, valid_events, rejected_records, silver_order_lines,
       superseded_valid_events,
       ROUND(100.0 * rejected_records / NULLIF(input_records, 0), 2) AS reject_pct
FROM quality_metrics;
