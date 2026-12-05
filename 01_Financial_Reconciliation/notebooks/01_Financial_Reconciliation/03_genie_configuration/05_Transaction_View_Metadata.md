# Transaction view metadata

`insurance_genie.gold.vw_financial_reconciliation` stacks the independent source snapshot, Landing view, Bronze table, Silver table, and Gold fact using `UNION ALL`. The [view SQL](../notebooks/01_Financial_Reconciliation/02_Reconciliation_Engine/01_Build_Financial_Reconciliation_Views.py) filters each stage to the configured lab batch and preserves repeated rows. The currency remains an exposed column for explicit isolation in queries.

| Column | Business meaning | Suggested synonyms |
| --- | --- | --- |
| `data_stage` | Processing stage that supplied the row. Values are SOURCE, LANDING, BRONZE, SILVER, and GOLD. | processing stage, pipeline layer |
| `transaction_id` | Premium transaction identifier. Pair with source system for business identity within the selected batch and currency. | transaction number, premium event ID |
| `policy_id` | Insurance policy identifier. A policy can have multiple transactions. | policy number, contract ID |
| `source_system` | Originating policy administration system, such as `GUIDEWIRE` or `LEGACY_PAS`. | origin system, PAS |
| `line_of_business` | Insurance product line, such as Commercial Auto. | LOB, product line |
| `state` | Transaction's business state code, such as NJ. | state code, jurisdiction |
| `transaction_type` | Premium event category such as renewal, new business, endorsement, or cancellation. | event type, premium transaction type |
| `transaction_date` | Business date of the premium transaction. | event date, transaction day |
| `accounting_date` | Date assigned for financial posting or reporting. | posting date, booking date |
| `accounting_period` | Accounting month in `YYYY-MM` format. | posting month, financial period |
| `premium_amount` | Signed written premium on this stage row, stored as `DECIMAL(18,2)`. | signed premium, written premium amount |
| `currency_code` | Currency denomination of the signed premium. The lab uses USD. | currency, ISO currency code |
| `batch_id` | Identifier for the reconciliation load or snapshot batch. | batch, load batch |

Compare scoped transaction identities across stages and retain the stage label in each result. Aggregate before joining when a stage can contain repeated rows.
