


import os
import pandas as pd
import streamlit as st

from agent import EnterpriseAgent

# --------------------------------------------------
# 1. Page configuration
# --------------------------------------------------

st.set_page_config(
    page_title="Enterprise Financial AI Assistant",
    page_icon="🤖",
    layout="wide"
)


# --------------------------------------------------
# 2. Validate environment configuration
# --------------------------------------------------

required_variables = [
    "DATABRICKS_HOST",
    "DATABRICKS_TOKEN",
    "GENIE_SPACE_ID"
]

missing_variables = [
    name
    for name in required_variables
    if not os.environ.get(name)
]

if missing_variables:

    st.error(
        "Missing environment configuration: "
        + ", ".join(missing_variables)
    )

    st.stop()


# --------------------------------------------------
# 3. Initialize session state
# --------------------------------------------------

if "messages" not in st.session_state:

    st.session_state.messages = []


if "agent" not in st.session_state:

    st.session_state.agent = EnterpriseAgent()

# --------------------------------------------------
# 3A. Sidebar configuration and conversation reset
# --------------------------------------------------

with st.sidebar:

    st.title("Enterprise Intelligence")

    st.caption(
        "Databricks Genie Enterprise AI"
    )

    # Reset the entire conversation

    if st.button(
        "New Conversation",
        type="primary",
        width="stretch"
    ):

        st.session_state.messages = []

        st.session_state.agent = EnterpriseAgent()

        st.rerun()

    st.divider()

    # Application configuration

    st.subheader("Configuration")

    st.caption("Foundation Model")

    st.write("GPT OSS 20B")

    st.caption("Genie Space")

    st.write("Financial Reconciliation Genie")

    st.caption("Environment")

    st.write("Databricks Free Edition")

    st.divider()

    # Environment configuration status

    st.subheader("Configuration Status")

    for variable in required_variables:

        if os.environ.get(variable):

            st.success(
                f"{variable}: Configured"
            )

        else:

            st.error(
                f"{variable}: Missing"
            )

    st.divider()

    # Session information

    st.subheader("Session Information")

    st.write(
        "Chat messages:",
        len(st.session_state.messages)
    )

    conversation_id = (
        st.session_state.agent.genie_conversation_id
    )

    if conversation_id:

        st.caption("Active Genie Conversation")

        st.code(
            conversation_id,
            language=None
        )

    else:

        st.caption(
            "No active Genie conversation"
        )

    st.divider()

    # Example questions

    st.subheader("Example Questions")

    st.markdown(
        """
        - What is our total Source-to-Gold GWP?
        - Break that down by source system.
        - Do we have financial discrepancies?
        - What is Medallion architecture?
        """
    )

# --------------------------------------------------
# 4. Application header
# --------------------------------------------------

st.title("Enterprise Financial AI Assistant")

st.caption(
    "Powered by Databricks Genie and Unity Gateway"
)

st.info(
    "Ask questions about financial reconciliation, "
    "Gross Written Premium, source systems, "
    "or general technical concepts."
)


# --------------------------------------------------
# 5. Reusable message rendering function
# --------------------------------------------------


# --------------------------------------------------
# 5. Reusable message rendering function
# --------------------------------------------------

def render_message(message):

    with st.chat_message(message["role"]):

        route = message.get("route")

        if route == "GENIE_TOOL":

            st.caption(
                "Route: Databricks Genie | Enterprise Data"
            )

        elif route == "DIRECT_LLM":

            st.caption(
                "Route: Foundation Model | General Knowledge"
            )

        # ------------------------------------------
        # Display AI-generated narrative
        # ------------------------------------------

        st.markdown(message["content"])

        # ------------------------------------------
        # Display actual Genie results
        # ------------------------------------------

        genie_results = message.get("genie_results") or []

        if not genie_results and message.get("genie_result"):

            genie_results = [message["genie_result"]]

        for result_number, genie_result in enumerate(
            genie_results, start=1
        ):

            st.divider()

            st.subheader("Actual Genie Query Results")

            st.caption(
                "Structured data retrieved directly "
                "from Databricks Genie."
            )

            query_results = genie_result.get(
                "query_results", []
            )

            for query_number, query in enumerate(
                query_results, start=1
            ):

                columns = query.get("columns", [])
                rows = query.get("rows", [])

                # Create dataframe directly from
                # actual Genie rows and columns

                df = pd.DataFrame(
                    rows,
                    columns=columns
                )

                st.markdown(
                    f"**Query {query_number} Results**"
                )

                st.dataframe(
                    df,
                    width="stretch",
                    hide_index=True
                )

                row_count = query.get(
                    "row_count", len(rows)
                )

                total_row_count = query.get(
                    "total_row_count"
                )

                total_chunk_count = query.get(
                    "total_chunk_count", 1
                )

                truncated = query.get(
                    "truncated", False
                )

                st.caption(
                    f"Rows retrieved: {row_count} | "
                    f"Total rows: {total_row_count}"
                )

                # Warn about incomplete results

                if (
                    truncated
                    or total_chunk_count > 1
                    or (
                        total_row_count is not None
                        and row_count < total_row_count
                    )
                ):

                    st.warning(
                        "The displayed result may be "
                        "incomplete. Additional result "
                        "chunks may be available."
                    )

                # Display generated SQL

                with st.expander(
                    f"View Generated SQL - Query {query_number}"
                ):

                    st.code(
                        query.get("sql", ""),
                        language="sql"
                    )

            # --------------------------------------
            # Display execution metadata
            # --------------------------------------

            with st.expander("View Execution Metadata"):

                st.json({
                    "conversation_id": genie_result.get(
                        "conversation_id"
                    ),
                    "message_id": genie_result.get(
                        "message_id"
                    ),
                    "status": genie_result.get(
                        "status"
                    ),
                    "query_count": len(query_results)
                })

            # --------------------------------------
            # Display suggested follow-up questions
            # --------------------------------------

            suggested_questions = genie_result.get(
                "suggested_questions", []
            )

            if suggested_questions:

                with st.expander(
                    "Suggested Follow-up Questions"
                ):

                    for suggested in suggested_questions:

                        st.markdown(f"- {suggested}")



# --------------------------------------------------
# 6. Display existing chat history
# --------------------------------------------------

for message in st.session_state.messages:

    render_message(message)


# --------------------------------------------------
# 7. Capture user input
# --------------------------------------------------

question = st.chat_input(
    "Ask a financial or general question..."
)


# --------------------------------------------------
# 8. Execute Enterprise AI Agent
# --------------------------------------------------

if question:

    user_message = {
        "role": "user",
        "content": question
    }

    st.session_state.messages.append(user_message)

    render_message(user_message)

    try:

        with st.spinner(
            "Analyzing your question..."
        ):

            result = st.session_state.agent.ask(
                question
            )

        assistant_message = {
            "role": "assistant",
            "content": (
                result["answer"]
                or "No answer was returned."
            ),
            "route": result["route"],
            "genie_result": result.get("genie_result"),
            "genie_results": result.get(
                "genie_results", []
            )
        }

        # --------------------------------------------------
        ##st.session_state.messages.append(
        ##    assistant_message
        #3)
        ##render_message(assistant_message)
        # --------------------------------------------------
        
        st.session_state.messages.append(assistant_message)

    except Exception:
        st.error(
            "The request could not be completed. "
            "Check the environment configuration and "
            "Databricks service availability. "
            "Restart the application before retrying."
        )
    else:
        st.rerun()

