

from agent import EnterpriseAgent


agent = EnterpriseAgent()

questions = [
    "What is our total Source-to-Gold GWP?",
    "Break that down by source system.",
    "What does GWP mean in insurance?",
    "What is Medallion architecture?",
    "Do we have any Source-to-Gold financial discrepancies?"
]

expected_routes = [
    "GENIE_TOOL",
    "GENIE_TOOL",
    "DIRECT_LLM",
    "DIRECT_LLM",
    "GENIE_TOOL"
]

original_conversation_id = None
passed = 0
total_checks = 0

for index, question in enumerate(questions):

    print("\n" + "=" * 70)
    print(f"TEST {index + 1}")
    print("QUESTION:", question)

    result = agent.ask(question)

    actual_route = result["route"]
    expected_route = expected_routes[index]

    print("\nEXPECTED ROUTE:", expected_route)
    print("ACTUAL ROUTE:", actual_route)

    total_checks += 1

    if actual_route == expected_route:
        print("ROUTE VALIDATION: PASS")
        passed += 1
    else:
        print("ROUTE VALIDATION: FAIL")

    print("\nFINAL ANSWER:")
    print(result["answer"])

    if result["genie_result"]:

        genie_result = result["genie_result"]

        conversation_id = (
            genie_result["conversation_id"]
        )

        print("\nGENIE CONVERSATION ID:")
        print(conversation_id)

        print("GENIE MESSAGE ID:")
        print(genie_result["message_id"])

        if original_conversation_id is None:
            original_conversation_id = conversation_id

        total_checks += 1

        if conversation_id == original_conversation_id:
            print("CONVERSATION VALIDATION: PASS")
            passed += 1
        else:
            print("CONVERSATION VALIDATION: FAIL")

        for query in genie_result["query_results"]:
            print("\nGENERATED SQL:")
            print(query["sql"])

            print("\nCOLUMNS:")
            print(query["columns"])

            print("\nACTUAL ROWS:")
            print(query["rows"])

    else:

        total_checks += 1

        if (
            agent.genie_conversation_id
            == original_conversation_id
        ):
            print("GENIE CONTEXT PRESERVED: PASS")
            passed += 1
        else:
            print("GENIE CONTEXT PRESERVED: FAIL")

print("\n" + "=" * 70)
print("FINAL VALIDATION SUMMARY")
print(f"Passed: {passed}/{total_checks}")

if passed == total_checks:
    print("OVERALL STATUS: PASS")
else:
    print("OVERALL STATUS: FAIL")
