import os
from dotenv import load_dotenv
from langchain.chat_models import init_chat_model
from langchain.agents import create_agent
import sys
import asyncio
from pathlib import Path
from langchain_mcp_adapters.client import MultiServerMCPClient   # MCP client that can hold many servers

# Path to the server file: langchain/ -> agents/ -> repo root -> mcp_servers/
SERVER_PATH = Path(__file__).resolve().parents[2] / "mcp_servers" / "kafka_server.py"
print(f"[config] server path = {SERVER_PATH}, exists = {SERVER_PATH.exists()}")



async def run_agent(question: str):
    """Load tools from the MCP server, build an agent, and ask one question."""
    load_dotenv()
    print("[agent] .env loaded")

    tools = await load_mcp_tools()                       # tools now come from the server, not local code
    print(f"[agent] got {len(tools)} tool(s) from MCP")

    llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")
    print("[agent] model created")

    agent = create_agent(llm, tools=tools)               # same create_agent as before
    print("[agent] agent built")

    result = await agent.ainvoke({"messages": [("user", question)]})   # async invoke: MCP tools are async
    print(f"[agent] finished with {len(result['messages'])} messages")

    for msg in result["messages"]:
        print(f"[history] {type(msg).__name__}: {msg.text[:100]}")

    print(f"[answer] {result['messages'][-1].text}")

async def load_mcp_tools():
    """Start the Kafka MCP server over stdio and turn its tools into LangChain tools."""
    """client = MultiServerMCPClient({
        "kafka": {                              # a name we choose for this server
            "command": sys.executable,          # the venv's Python, so mcp is installed
            "args": [str(SERVER_PATH)],
            "transport": "stdio",               # the client starts the server as a subprocess
        },
    })"""

    hTTPclient = MultiServerMCPClient({
        "kafka": {                              # a name we choose for this server
            "url": "http://127.0.0.1:8000/mcp",   # connect to the running server
            "transport": "streamable_http",               # the client starts the server as a subprocess
        },
    })

    print("[mcp] client created with 1 server: kafka")

    tools = await hTTPclient.get_tools()            # handshake + tools/list, then wraps each tool
    print(f"[mcp] loaded {len(tools)} tool(s)")

    for t in tools:
        print(f"[mcp]   - {t.name}: {t.description[:60]}")
    return tools


if __name__ == "__main__":
    #asyncio.run(load_mcp_tools())               # MCP calls are async, so we run an event loop
    asyncio.run(run_agent("Is the orders-consumer group lagging? Which partition is worst?"))
