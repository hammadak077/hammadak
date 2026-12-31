-- Monthly performance by product category and sales region.
SELECT d.year, d.month, p.category, f.region,
       COUNT(*) AS transaction_count,
       SUM(f.quantity) AS units_sold,
       ROUND(SUM(f.revenue_cents) / 100.0, 2) AS revenue_usd
FROM fact_transaction f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_product p ON f.product_key = p.product_key
GROUP BY d.year, d.month, p.category, f.region
ORDER BY d.year, d.month, revenue_usd DESC;

-- Source-to-target reconciliation (input = loaded + rejected + duplicates).
SELECT source_file, input_rows, loaded_rows, rejected_rows, duplicate_rows,
       input_rows - loaded_rows - rejected_rows - duplicate_rows AS reconciliation_gap
FROM ingestion_manifest
ORDER BY source_file;

-- Quality issues for upstream review.
SELECT reason, COUNT(*) AS rejected_count
FROM rejected_transaction
GROUP BY reason
ORDER BY rejected_count DESC;
