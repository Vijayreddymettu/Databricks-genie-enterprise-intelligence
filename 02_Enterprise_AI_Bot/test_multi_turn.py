

import json
from genie_client import GenieClient


client = GenieClient()

# Reuse the conversation from our successful test
conversation_id = "01f1f0e35b0b17a888e524ef9a09cedf"

question = "Break that down by source system."

print("\n=== FOLLOW-UP QUESTION ===")
print(question)

print("\n=== EXISTING CONVERSATION ID ===")
print(conversation_id)

response = client.ask(
    question=question,
    conversation_id=conversation_id
)

print("\n=== FOLLOW-UP RESPONSE ===")
print(json.dumps(response, indent=4))

print("\n=== CONVERSATION VALIDATION ===")

if response["conversation_id"] == conversation_id:
    print("PASS: Same conversation ID retained.")
else:
    print("FAIL: Conversation ID changed.")
