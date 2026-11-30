"""MCP server: lets any MCP client (and the model behind it) ask the governed metrics by name. It never writes SQL and has no
data access of its own: every tool calls the query endpoint, so the metric definitions, the quality rules and the limits are the
ones in one place (components/api/app/metrics.yaml)."""
import os
from pathlib import Path
from typing import Literal

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

API = os.getenv("API_URL", "http://api:8000")
TIMEOUT_S = float(os.getenv("MCP_TIMEOUT_S", "30"))
GUIDE = (Path(__file__).parent / "guide.md").read_text()  # what the model is told about using the tools
# The server is published on 127.0.0.1 only; Host checking is off because inside the container it listens on 0.0.0.0.
mcp = FastMCP("health-metrics", host="0.0.0.0", port=int(os.getenv("MCP_PORT", "8001")),
              transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
              instructions=GUIDE)


def call(method, path, **kw):
    try:
        r = httpx.request(method, API + path, timeout=TIMEOUT_S, **kw)
    except httpx.HTTPError:
        raise RuntimeError("the query endpoint is not reachable")
    if r.status_code >= 400:  # the endpoint's messages are already safe to show
        raise RuntimeError(f"{r.status_code}: {r.text[:500]}")
    return r.json()


@mcp.resource("guide://health-metrics", mime_type="text/markdown")
def guide() -> str:
    """How to use these tools: the steps, question-to-call examples and what to say when the data does not support an answer."""
    return GUIDE


@mcp.tool()
def data_range() -> dict:
    """The first and last local day the data covers. Call this first: relative dates ("last week") are relative to `last_day`."""
    d = call("POST", "/metrics/coverage/query", json={"agg": "count"})["day_range"]
    return {"first_day": d["first_day"], "last_day": d["last_day"], "synthetic": True}


@mcp.tool()
def list_metrics() -> list[dict]:
    """List the governed metrics: name, title, unit, grain (what one value is) and a description of how it is defined."""
    return call("GET", "/metrics")


@mcp.tool()
def describe_metric(name: str) -> dict:
    """Describe one metric: its definition, unit, grain and the quality rules applied."""
    return call("GET", f"/metrics/{name}")


@mcp.tool()
def query_metric(metric: str, agg: Literal["avg", "min", "max", "sum", "count", "p50", "p95"] = "avg",
                 group_by: list[Literal["user", "day", "week", "month"]] | None = None, users: list[str] | None = None,
                 from_day: str | None = None, to_day: str | None = None, order_by: Literal["group", "value"] = "group",
                 order: Literal["asc", "desc"] = "asc", limit: int = 100) -> dict:
    """Query a governed metric (see list_metrics for the names). Each metric has one value per user and local day (or night);
    `agg` combines those values (for a share of days or nights use avg; for a number of them use sum), `group_by` splits the answer
    (up to two of user, day, week, month; weeks start on Monday). `users` are ids like u0042; omit for everyone.
    `from_day` and `to_day` are local days, YYYY-MM-DD, both inclusive. To rank users use group_by=["user"], order_by="value",
    order="desc" and a limit. The answer says the unit, how many values it rests on, the range and the rules applied;
    status no_data_in_range means nothing matched, which is not a result of zero."""
    body = {"agg": agg, "group_by": group_by or [], "order_by": order_by, "order": order, "limit": limit}
    body |= {k: v for k, v in {"users": users, "from": from_day, "to": to_day}.items() if v}
    return call("POST", f"/metrics/{metric}/query", json=body)


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
