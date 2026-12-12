import os
from dotenv import load_dotenv
from langchain.chat_models import init_chat_model
from langchain.agents import create_agent
import sys
import asyncio
from pathlib import Path
from langchain_mcp_adapters.client import MultiServerMCPClient
import random # MCP client that can hold many servers

# Path to the server file: langchain/ -> agents/ -> repo root -> mcp_servers/
SERVER_PATH = Path(__file__).resolve().parents[2] / "mcp_servers" / "kafka_server.py"
print(f"[config] server path = {SERVER_PATH}, exists = {SERVER_PATH.exists()}")



async def run_agent(question: str):
    """Load tools from the MCP server, build an agent, and ask one question."""
    load_dotenv()
    print("[agent] .env loaded")

   # tools = await load_mcp_tools()                       # tools now come from the server, not local code
    tools = await load_mcp_tools_safe()                          # never crashes now
    print(f"[agent] got {len(tools)} tool(s) from MCP")

    if not tools:                                                # degrade gracefully
        print("[answer] Monitoring tools are unavailable right now (Kafka MCP server unreachable). "
              "Check that the kafka-mcp container is running: docker compose ps kafka-mcp")
        return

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

async def load_mcp_tools_safe(attempts: int = 3, base_delay: float = 1.0):
    """Try to load MCP tools a few times; return [] instead of crashing if the server stays down."""
    for attempt in range(1, attempts + 1):
        print(f"[safe] attempt {attempt}/{attempts}: loading MCP tools")
        try:
            tools = await load_mcp_tools()                      # the real connection
            print(f"[safe] success: {len(tools)} tool(s)")
            return tools
        except Exception as exc:                                # connection refused arrives as an ExceptionGroup
            print(f"[safe] failed: {type(exc).__name__}")

            if attempt == attempts:                             # out of attempts: give up cleanly
                print("[safe] giving up; continuing with no MCP tools")
                return []

            delay = base_delay * (2 ** (attempt - 1))           # exponential backoff: 1s, 2s, 4s...
            delay += random.uniform(0, 0.5)                     # jitter so many agents don't retry together
            print(f"[safe] waiting {delay:.1f}s before retrying")
            await asyncio.sleep(delay)

async def load_mcp_tools():
    """Start the Kafka MCP server over stdio and turn its tools into LangChain tools."""
    """client = MultiServerMCPClient({
        "kafka": {                              # a name we choose for this server
            "command": sys.executable,          # the venv's Python, so mcp is installed
            "args": [str(SERVER_PATH)],
            "transport": "stdio",               # the client starts the server as a subprocess
        },
    })"""

    client = MultiServerMCPClient({
        "kafka": {                              # a name we choose for this server
            "url": "http://127.0.0.1:8000/mcp",   # connect to the running server
            "transport": "streamable_http",               # the client starts the server as a subprocess
        },
        "prometheus": {
            "command": sys.executable,                   # Prometheus MCP, stdio for now
            "args": [str(SERVER_PATH.parent / "prometheus_server.py")],
            "transport": "stdio",
        },
    })

    print("[mcp] client created with 2 servers: kafka, prometheus")

    tools = await client.get_tools()            # handshake + tools/list, then wraps each tool
    print(f"[mcp] loaded {len(tools)} tool(s)")

    for t in tools:
        print(f"[mcp]   - {t.name}: {t.description[:60]}")
    return tools


if __name__ == "__main__":
    #asyncio.run(load_mcp_tools())               # MCP calls are async, so we run an event loop
    #asyncio.run(run_agent("Is the orders-consumer group lagging? Which partition is worst?"))
    #asyncio.run(run_agent("Is the orders-consumer group lagging, and is the lag growing or shrinking over the last 10 minutes?"))  # for to query kafka and prometheus MCP servers
    asyncio.run(run_agent("Why is the orders-consumer lag flat? Investigate and tell me the cause.")) #for mcp describe group mcp server testing
