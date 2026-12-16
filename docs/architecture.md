# Architecture

## Layers

| Layer | Responsibility | What it guarantees |
| --- | --- | --- |
| Bronze | Store the source files as text, with file name and load time | The source has the expected columns and is not empty |
| Silver | Apply types, remove duplicates, validate values and references | Unique keys, no missing required values, every order has a customer, every order line has an order and a product |
| Quarantine | Keep the rows that Silver rejected | Every rejected row has a reason |
| Gold | Build tables for reporting | All revenue tables add up to the same total as `sales_fact` |

## Decisions

**Bronze keeps everything as text.** With schema inference, a single bad value can change the type of a whole column. Here, types are applied in Silver, where a value that cannot be parsed is quarantined.

**Rejected rows are stored, not dropped.** Each Silver table must satisfy `source = valid + rejected + duplicates`. Otherwise the run stops.

**A missing email does not reject a customer.** Their orders are real revenue. Dropping the customer would leave sales without a name.

**Money uses decimals.** Floating-point sums can drift, which would make the check between Gold tables unreliable.

**Average order value is revenue divided by orders.** An average over the fact table would give the value per order line, because an order can have several lines.

**Return rate is based on delivered orders.** Cancelled and shipped orders have not been delivered, so they cannot have been returned.

**Every run replaces the tables.** A re-run gives the same result and never duplicates data.

## Limitations

- Each run is a full load. With larger volumes, the next step would be incremental loads with Delta `MERGE`.
- The tables are not partitioned, because the sample data is small.
- `customer_lifetime_value` is historical revenue, not a prediction.
