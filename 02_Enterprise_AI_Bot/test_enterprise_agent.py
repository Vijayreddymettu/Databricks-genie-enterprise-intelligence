

import json
from agent import EnterpriseAgent


agent = EnterpriseAgent()

question = (
    "What is our overall Source-to-Gold financial "
    "reconciliation status? Include GWP, transaction "
    "counts, financial variance and exceptions."
)

print("\n=== ENTERPRISE AI AGENT TEST ===")
print("QUESTION:", question)

result = agent.ask(question)

print("\n=== SELECTED ROUTE ===")
print(result["route"])

print("\n=== FINAL LLM ANSWER ===")
print(result["answer"])

print("\n=== ACTUAL GENIE TOOL RESULTS ===")
print(json.dumps(
    result["genie_result"],
    indent=4
))
