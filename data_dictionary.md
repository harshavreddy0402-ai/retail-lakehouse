# Data dictionary

## Raw order events (JSON Lines)

All values are represented as strings in the sample source. Each event contains one order line.

| Field | Validation or behavior |
|---|---|
| order_line_id | Nonempty business key for current line |
| order_id | Nonempty parent order identifier |
| customer_id | Nonempty fictional customer ID |
| product_id | Nonempty product identifier |
| region | Trimmed and normalized to two uppercase letters |
| quantity | Positive integer, no fractional units |
| unit_price | Nonnegative decimal, at most two fractional digits, precision 12 |
| status | COMPLETED, CANCELLED or RETURNED |
| ordered_at | ISO 8601 timestamp with offset, normalized to UTC |
| updated_at | ISO 8601 timestamp not earlier than ordered_at |

Malformed lines remain in Bronze and are copied to quarantine. A bad record can have multiple error codes. Source path and a raw-payload hash provide traceability; the hash is a deterministic tie-breaker, not a security or anonymization mechanism.

## Output tables

| Path | Grain | Contents |
|---|---|---|
| bronze/orders | Raw record | raw_json, source_file, record_hash |
| silver/orders | One valid latest row per order_line_id | IDs, region, typed quantity and decimal price, current status, timestamps, provenance |
| silver/quarantine | Rejected raw record | Provenance, raw JSON, array of error codes |
| gold/daily_sales | UTC order date × region | order_lines, orders, completed_lines, cancelled_lines, returned_lines, units_sold, sales_amount |
| gold/quality_metrics | One snapshot | input_records, valid_events, rejected_records, silver_order_lines, superseded_valid_events |

Reconciliation: input_records = valid_events + rejected_records; valid_events = silver_order_lines + superseded_valid_events.
