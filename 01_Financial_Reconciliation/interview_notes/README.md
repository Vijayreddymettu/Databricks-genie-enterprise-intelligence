# Interview preparation

## 60-second narrative
I built a hands-on Databricks Free Edition financial reconciliation prototype using 10,000 synthetic insurance premium transactions. I implemented landing, Bronze ingestion with Auto Loader, Silver validation and Delta MERGE, and Gold financial data products. I exposed deterministic reconciliation views to a dashboard and Genie. Finance can ask natural-language questions and drill down from aggregate GWP discrepancies to individual transactions. I injected a $5,000 Gold premium mismatch; Genie identified one exception despite matching transaction counts, then narrowed it to Guidewire Commercial Auto in May and traced the affected policy and transaction. I reviewed generated SQL and identified currency isolation and unsupported causal inference as limitations. This is a portfolio lab, not a production deployment.

## Likely questions
- Why Genie instead of only Power BI? Dashboard provides repeatable KPIs; Genie enables ad hoc follow-up investigation on governed data.
- How do you ensure financial accuracy? Deterministic SQL controls, signed premiums, common grain, batch/currency isolation, independent SQL checks. Genie is not the accounting system of record.
- How do you prevent hallucination? Curated examples, metadata, instructions, generated SQL inspection and benchmark tests; never assume instructions guarantee correctness.
- How do you recover? Capture Delta version, isolate test writes, restore only when safe and validate totals and exceptions. Final recovery evidence is incomplete in this lab.
- How would you secure production? Least-privilege Unity Catalog grants, identity-based access, audit logs and restricted data exposure. Production security testing was not performed.
- What did you actually build? Eight exported notebooks, dashboard and Genie configuration, controlled financial discrepancy demonstration. External chatbot is a separate planned project.
