import os
import sys
import httpx                                   # HTTP client; already installed as a dependency of mcp


def log(msg: str) -> None:
    """Print to stderr so stdio mode never breaks."""
    print(msg, file=sys.stderr, flush=True)


try:
    from mcp.server.mcpserver import MCPServer as Server   # type: ignore  (mcp 2.x)
    log_version = "2.x (MCPServer)"
except ModuleNotFoundError:
    from mcp.server.fastmcp import FastMCP as Server       # mcp 1.x
    log_version = "1.x (FastMCP)"

mcp = Server("prometheus")
log(f"[server] created with mcp {log_version}")

# localhost:9090 on the Mac, prometheus:9090 inside Docker
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://localhost:9090")
log(f"[config] PROMETHEUS_URL = {PROMETHEUS_URL}")


@mcp.tool()
def query_prometheus(promql: str) -> dict:
    """Run a read-only PromQL instant query and return the current values.

    Args:
        promql: A PromQL expression, for example sum(kafka_consumergroup_lag) by (topic).
    """
    log(f"    [prom] 1. query: {promql}")

    url = f"{PROMETHEUS_URL}/api/v1/query"                      # Prometheus HTTP API, read-only
    log(f"    [prom] 2. calling {url}")

    response = httpx.get(url, params={"query": promql}, timeout=5)   # short timeout: fail fast
    log(f"    [prom] 3. HTTP status = {response.status_code}")

    body = response.json()
    log(f"    [prom] 4. prometheus status = {body.get('status')}")

    if body.get("status") != "success":                          # bad PromQL, for example
        log(f"    [prom] 5. error: {body.get('error')}")
        return {"error": body.get("error", "query failed")}

    results = body["data"]["result"][:20]                        # cap the size so we don't flood the model
    log(f"    [prom] 5. got {len(body['data']['result'])} series, returning {len(results)}")

    simplified = [{"labels": r["metric"], "value": r["value"][1]} for r in results]
    log(f"    [prom] 6. returning {simplified}")
    return {"query": promql, "series": simplified}


if __name__ == "__main__":
    log("[server] starting on stdio")
    mcp.run(transport="stdio")
