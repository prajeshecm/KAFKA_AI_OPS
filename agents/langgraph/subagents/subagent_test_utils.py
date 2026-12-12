"""subagent_test_utils.py - run one subagent alone and print its report."""
import os
import sys
from dotenv import load_dotenv
from langchain.chat_models import init_chat_model


async def run_subagent_test(make_subagent, task: str):
    load_dotenv()
    print("[test] .env loaded")

    # Reuse the retry-safe MCP loader from agents/langchain (two folders up, then langchain)
    sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", "langchain"))
    from lc_mcp_agent import load_mcp_tools_safe

    all_tools = await load_mcp_tools_safe()
    print(f"[test] {len(all_tools)} tool(s) loaded from MCP")

    llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")
    agent = make_subagent(llm, all_tools)

    print(f"[test] task: {task}")
    result = await agent.ainvoke({"messages": [("user", task)]})

    report = result["structured_response"]                 # a SubagentReport object
    print(f"[test] private messages inside subagent: {len(result['messages'])}")
    print("[test] report the supervisor would see:")
    print(report.model_dump_json(indent=2))
    return report
