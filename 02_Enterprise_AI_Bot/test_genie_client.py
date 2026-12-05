

import json
from genie_client import GenieClient


client = GenieClient()

space = client.get_space()

print("\n=== GENIE CONNECTION ===")
print("Connected to:", space["title"])

question = (
    "What is the overall Source-to-Gold financial "
    "reconciliation status? Show total GWP, "
    "transaction counts, financial variance "
    "and exception count."
)

print("\n=== QUESTION ===")
print(question)

response = client.ask(question)

print("\n=== GENIE RESPONSE ===")
print(json.dumps(response, indent=4))
