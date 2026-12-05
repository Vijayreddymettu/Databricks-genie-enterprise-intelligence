# Summary view metadata

`insurance_genie.gold.vw_financial_reconciliation_summary` has one row per path, source and target stage, batch, accounting period, source system, line of business, state, transaction type, and currency. The [view SQL](../notebooks/01_Financial_Reconciliation/02_Reconciliation_Engine/01_Build_Financial_Reconciliation_Views.py) first groups rows within each stage by the reporting dimensions plus `transaction_id`. It then full-outer-joins the grouped keys for each path using null-safe equality and rolls up the comparison results. Here, “source” means the upstream side of the selected path.

| Column | Business meaning | Suggested synonyms |
| --- | --- | --- |
| `reconciliation_path` | Named pair of stages being compared. | comparison path, reconciliation route |
| `source_stage` | Upstream stage of the comparison. | from stage, upstream stage |
| `target_stage` | Downstream stage of the comparison. | to stage, downstream stage |
| `batch_id` | Identifier for the reconciliation load or snapshot batch. | batch, load batch |
| `accounting_period` | Accounting month in `YYYY-MM` format. | posting month, financial period |
| `source_system` | Originating policy administration system, such as `GUIDEWIRE` or `LEGACY_PAS`. | origin system, PAS |
| `line_of_business` | Insurance product line, such as Commercial Auto. | LOB, product line |
| `state` | Transaction's business state code, such as NJ. | state code, jurisdiction |
| `transaction_type` | Premium event category such as renewal, new business, endorsement, or cancellation. | event type, premium transaction type |
| `currency_code` | Currency denomination of the signed premium. The lab uses USD. | currency, ISO currency code |
| `source_records` | Number of upstream rows, including duplicate rows. | upstream row count, source rows |
| `target_records` | Number of downstream rows, including duplicate rows. | downstream row count, target rows |
| `record_variance` | Target record count minus source record count. | row count difference, record delta |
| `source_transactions` | Number of comparison keys present upstream. | upstream transaction count, source key count |
| `target_transactions` | Number of comparison keys present downstream. | downstream transaction count, target key count |
| `transaction_variance` | Target comparison-key count minus source comparison-key count. | transaction count difference, key count delta |
| `source_gwp` | Sum of signed upstream premiums. Missing or null key totals contribute zero. | upstream GWP, source gross written premium |
| `target_gwp` | Sum of signed downstream premiums. Missing or null key totals contribute zero. | downstream GWP, target gross written premium |
| `net_gwp_variance` | Sum of target-minus-source GWP differences across comparison keys. | net premium difference, signed GWP delta |
| `absolute_gwp_variance` | Sum of absolute target-minus-source GWP differences across comparison keys. | absolute premium variance, gross discrepancy amount |
| `missing_transactions` | Number of keys present upstream and absent downstream. | missing target keys, dropped transactions |
| `unexpected_transactions` | Number of keys present downstream and absent upstream. | target-only keys, extra transactions |
| `duplicate_key_count` | Number of keys with more than one row on either side, counted once per key. | duplicate keys, duplicate transaction groups |
| `premium_mismatch_count` | Number of keys with unequal premium sums after missing or null totals are treated as zero. | premium difference count, GWP mismatch count |
| `null_premium_key_count` | Number of keys with at least one null premium row on either side. | null amount keys, missing premium values |
| `exception_count` | Number of keys with any exception, including absence, unequal row counts, duplicates, different premium totals, or null premiums. Each affected comparison key contributes one. | affected comparison keys, financial exceptions |
| `reconciliation_status` | PASS when exception count, record variance, transaction variance, net GWP variance, and absolute GWP variance are all zero. Otherwise FAIL. | reconciliation result, pass or fail |

Exception categories can overlap. For example, a missing key with a nonzero premium can also contribute to premium mismatches. A changed reporting dimension can produce a missing key in one group and an unexpected key in another, so summed transaction and exception counts can count the same business identity in multiple groups.
