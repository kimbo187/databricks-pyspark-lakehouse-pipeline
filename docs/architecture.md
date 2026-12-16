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

**The first run loads everything, later runs only load new batches.** A batch is a dated folder with new and changed rows. Bronze stores the batch, and Silver is updated with Delta `MERGE`.

**A failed run can simply be started again.** A batch is marked as loaded only when all layers are done. Loading it again replaces its own rows in Bronze and quarantine, so nothing is duplicated.

**Older batches never overwrite newer ones.** Each Silver row records the batch that last changed it, and `MERGE` compares the two.

**Gold is rebuilt in full.** A changed order can affect an old month, a customer segment and a product ranking at the same time. A rebuild is simple and always correct, and it is fast at this size.

## Limitations

- With much larger volumes, Gold should also be updated incrementally, for example only for the months that changed.
- The tables are not clustered by date, because the sample data is small.
- Rows that are deleted in the source are not detected. A batch can add and change rows, but not remove them.
- The new batches are files in the repository. In a real system, they would be delivered by a source system.
- `customer_lifetime_value` is historical revenue, not a prediction.

## From code to production

```mermaid
flowchart LR
    PR[Pull request] --> T[Lint, tests and full runs]
    T --> M[Merge to main]
    M --> D[Deploy the bundle to Databricks]
    D --> R[Run the job]
    R --> S[Scheduled daily run]
```

The job, its schedule and its settings are described in `databricks.yml`, so nothing is configured by hand in the workspace. There are two targets: `dev` writes to the schema `lakehouse_dev`, and `prod` writes to `lakehouse`.
