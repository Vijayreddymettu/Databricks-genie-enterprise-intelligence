# Configuration and known limitations

This is a manual reconstruction from repository notes, view SQL, and selected screenshots. The proposed synonym set and six curated queries were prepared from that evidence. The exact saved settings and full conversation are unavailable in the repository, which contains no native Genie export.

## Configure the lab agent

1. Follow the [lab build order](../../../README.md) in an isolated workspace and make both Unity Catalog views queryable. The validation notebook contains a controlled mutation and a historical restore. Review cells individually.
2. Create or configure **Financial Reconciliation Genie** with the lab SQL warehouse and the two views listed in the [agent description](01_Agent_Description.md). Configure workspace access and Unity Catalog read permissions for intended users. [Databricks setup documentation](https://docs.databricks.com/gcp/en/genie-agents/set-up)
3. Add the [starter questions](02_Common_Questions.md), copy the [general instructions](03_General_Instructions.md), and fill in view and column context from the [summary](04_Summary_View_Metadata.md) and [transaction](05_Transaction_View_Metadata.md) metadata.
4. Add each [curated query](06_Curated_SQL_Examples.sql) with its matching business question. Validate the SQL on the lab warehouse before treating it as a verified example. [Databricks tuning documentation](https://docs.databricks.com/aws/en/genie-agents/tune-quality)
5. Replay the investigation and inspect generated SQL on each turn for stage or path, batch, currency, and comparison grain. Cross-check results with the deterministic views and record post-recovery totals, count differences, and exception counts.

## Known limitations and evidence

- **Recurring currency omission.** Earlier ad hoc SQL omitted batch and currency isolation and exception metrics. A curated example improved a subsequent Legacy PAS query, but later follow-ups again omitted currency. The dataset contains only USD. Multi-currency behavior and currency conversion are unvalidated. [Test results](../../../test_results/README.md)
- **Causal inference.** Genie attributed the mismatch to a Silver-to-Gold transformation error. The trace establishes that Gold is the first divergent stage. The validation notebook records a deliberate Gold fact update as the cause of this controlled case. [Transaction evidence](../../../screenshots/03_transaction.png) · [Stage trace](../../../screenshots/04_stage_trace.png)
- **Controlled discrepancy.** The notebook adds USD 5,000 to the Guidewire Gold premium for `TXN-00000001`. The demonstrated Source-to-Gold result has one financial exception and zero transaction count variance. The separately stored monthly GWP aggregate was not refreshed by the injected update. The reconciliation views reflect the fact. [Test results](../../../test_results/README.md)
- **Recovery evidence is incomplete.** The test record identifies version 1 and the notebook contains a historical RESTORE. The partial screenshot confirms the Source GWP cell of USD 92,497,348.23. Target GWP is clipped, and the variance and exception outputs are outside the crop. Final zero-variance recovery remains unconfirmed. Use a recovery version captured in the current isolated run. [Partial recovery screenshot](../../../screenshots/05_recovery_partial.png)
- **Validation coverage.** Formal benchmarks, production permission testing, multi-currency validation, and Gold-to-GL reconciliation were not completed. The curated SQL was reviewed statically against the exported implementation. Databricks execution results for these examples are unavailable. [Test results](../../../test_results/README.md)
