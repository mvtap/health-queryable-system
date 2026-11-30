"""Query endpoint (Bonus 1, ADR 0003): structured filters in, JSON rows out. Read-only: it only ever builds SELECTs."""
import logging
import os
import threading
import uuid
from contextlib import closing
from datetime import date
from typing import Annotated, Any, Literal

import requests
import trino
from fastapi import Body, FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from . import semantic
from .semantic import METRICS
from .sql import AGGS, GROUPS, UNITS, build

log = logging.getLogger("uvicorn.error")
TIMEOUT_S = int(os.getenv("QUERY_TIMEOUT_S", "20"))
MAX_ROWS = int(os.getenv("MAX_ROWS", "1000"))
MAX_CONCURRENT = int(os.getenv("MAX_CONCURRENT_QUERIES", "8"))
slots = threading.BoundedSemaphore(MAX_CONCURRENT)  # queries in flight; beyond that the caller gets 429
MIN_DAY, MAX_DAY = date(1970, 1, 1), date(2100, 1, 1)

DESCRIPTION = """
Query synthetic wearable health data (heart rate, steps, sleep stages, workouts) with structured filters.

**Rules applied for you** (one place, same for every caller):
- The data comes from the **curated** layer: a re-sent event counts **once** (the first copy is kept), and it holds only readings that passed the quality rules of the data contract. Errors that follow from the row itself are **corrected** (a duration that does not match the start and end, a swapped peak and average heart rate); the response's SQL shows the corrected columns.
- Readings the device flagged `suspect`, and readings no rule could fix (an impossible heart rate, an event that ends before it starts), are in **quarantine** and left out. Choose the layer with `layer`: `curated` (default), `quarantine` (only the rejected ones, with their reasons: group by `reason`) or `all`. The raw layer is not offered here: it is as received, for engineers, through the query engine.
- Days, weeks and months are the user's **local** ones: event time plus the offset the device reported. `from` and `to` are local days, both inclusive.
- A week starts on Monday.

The response always says what was used: the unit, how many readings, the first and last reading, the rules applied and the SQL that ran.
The endpoint is read-only, answers within a time limit and returns at most `limit` rows (`truncated` tells you when more existed).
The data is synthetic: no real people.
"""
app = FastAPI(title="Health data query endpoint", version="0.1.0", description=DESCRIPTION)


class Query(BaseModel):
    model_config = ConfigDict(extra="forbid")  # a misspelt or retired field is an error, not silently ignored

    metric: Literal["heart_rate", "steps", "sleep_stage", "workout"] = Field(
        description="What to measure. `heart_rate` is in bpm, `steps` counts steps per 5-minute chunk, `sleep_stage` and "
                    "`workout` are durations in seconds.")
    agg: Literal[tuple(AGGS)] = Field(  # type: ignore[valid-type]
        default="avg", description="How to combine the readings. `p50` and `p95` are (approximate) percentiles.")
    group_by: list[Literal[tuple(GROUPS)]] = Field(  # type: ignore[valid-type]
        default_factory=list, max_length=2,
        description="Up to two of `user`, `day`, `week`, `month`, `reason` (one row per rule that fired, from `dq_flags`; most useful with layer `quarantine`). Empty gives one row for everything selected.")
    users: list[Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,32}$")]] | None = Field(
        default=None, min_length=1, max_length=1000, examples=[["u0001", "u0002"]],
        description="Only these users (pseudonymous ids like `u0042`; letters, digits, `_` and `-`, up to 32 characters). "
                    "At least one; omit for all users.")
    from_: date | None = Field(default=None, alias="from", ge=MIN_DAY, le=MAX_DAY, examples=["2026-10-01"],
                               description="First local day, inclusive, from 1970-01-01 to 2100-01-01. Omit for no lower bound.")
    to: date | None = Field(default=None, ge=MIN_DAY, le=MAX_DAY, examples=["2026-10-31"],
                            description="Last local day, inclusive, from 1970-01-01 to 2100-01-01. Omit for no upper bound.")
    workout_type: Literal["walk", "run", "cycle", "strength", "hiit"] | None = Field(
        default=None, description="Only this kind of workout. Only for metric `workout`.")
    sleep_stage: Literal["awake", "light", "deep", "rem"] | None = Field(
        default=None, description="Only this sleep stage. Only for metric `sleep_stage`.")
    layer: Literal["curated", "quarantine", "all"] = Field(
        default="curated", description="Where to read: `curated` (valid readings, errors that follow from the row corrected), "
                                       "`quarantine` (the readings no rule could fix, values as received) or `all` of them.")
    order_by: Literal["group", "value"] = Field(
        default="group", description="Sort by the grouping columns, or by the computed value (for top-N).")
    order: Literal["asc", "desc"] = Field(default="asc", description="Sort direction.")
    limit: int = Field(default=100, ge=1, le=MAX_ROWS, description=f"Most rows to return (1 to {MAX_ROWS}).")

    @model_validator(mode="after")
    def check(self):
        if self.from_ and self.to and self.from_ > self.to:
            raise ValueError("'from' must not be after 'to'")
        if self.workout_type and self.metric != "workout":
            raise ValueError("workout_type only applies to metric 'workout'")
        if self.sleep_stage and self.metric != "sleep_stage":
            raise ValueError("sleep_stage only applies to metric 'sleep_stage'")
        if len(set(self.group_by)) != len(self.group_by):
            raise ValueError("group_by has a repeated value")
        return self


class Column(BaseModel):
    name: str
    unit: str | None = Field(description="Unit of the value column (`bpm`, `count`, `s`); null for grouping columns.")


class TimeRange(BaseModel):
    basis: str = Field(description="Always `user local time`.")
    first_reading: str | None = Field(description="Local time of the earliest reading used; null when none.")
    last_reading: str | None = Field(description="Local time of the latest reading used; null when none.")


class Definition(BaseModel):
    metric: str
    aggregation: str
    rules: list[str] = Field(description="The quality rules applied to this answer.")


class MetricQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")

    agg: Literal[tuple(AGGS)] = Field(  # type: ignore[valid-type]
        default="avg", description="How to combine the metric's values (one per user and day or night).")
    group_by: list[Literal[tuple(semantic.GROUPS)]] = Field(  # type: ignore[valid-type]
        default_factory=list, max_length=2, description="Up to two of `user`, `day`, `week`, `month`. Empty gives one row.")
    users: list[Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,32}$")]] | None = Field(
        default=None, min_length=1, max_length=1000, examples=[["u0001"]], description="Only these users; omit for all.")
    from_: date | None = Field(default=None, alias="from", ge=MIN_DAY, le=MAX_DAY, examples=["2026-10-01"],
                               description="First local day, inclusive.")
    to: date | None = Field(default=None, ge=MIN_DAY, le=MAX_DAY, examples=["2026-10-31"], description="Last local day, inclusive.")
    order_by: Literal["group", "value"] = Field(default="group", description="Sort by the grouping columns, or by the value (top-N).")
    order: Literal["asc", "desc"] = Field(default="asc")
    limit: int = Field(default=100, ge=1, le=MAX_ROWS, description=f"Most rows to return (1 to {MAX_ROWS}).")

    @model_validator(mode="after")
    def check(self):
        if self.from_ and self.to and self.from_ > self.to:
            raise ValueError("'from' must not be after 'to'")
        if len(set(self.group_by)) != len(self.group_by):
            raise ValueError("group_by has a repeated value")
        return self


class MetricInfo(BaseModel):
    name: str
    title: str
    unit: str
    grain: str
    description: str
    rules: list[str]


class DayRange(BaseModel):
    basis: str = Field(description="Always `user local day`.")
    first_day: str | None
    last_day: str | None


class MetricResponse(BaseModel):
    status: Literal["ok", "no_data_in_range"]
    metric: MetricInfo
    columns: list[Column]
    rows: list[dict[str, Any]]
    row_count: int
    truncated: bool
    values_used: int = Field(description="How many metric values (user-days or nights) are behind the answer.")
    day_range: DayRange
    definition: Definition
    sql: str


def info(name):
    m = METRICS[name]
    description, rules = semantic.shown(name)
    return {"name": name, "title": m["title"], "unit": m["unit"], "grain": m["grain"], "description": description, "rules": rules}


metric_sql = semantic.build


class QueryResponse(BaseModel):
    status: Literal["ok", "no_data_in_range"] = Field(
        description="`no_data_in_range` means no readings matched the filters, which is different from a result of zero.")
    columns: list[Column]
    rows: list[dict[str, Any]] = Field(description="One object per group; the computed number is under `value`.")
    row_count: int
    truncated: bool = Field(description="True when more rows existed than `limit`.")
    readings_used: int = Field(description="How many readings (after de-duplication and exclusions) are behind the answer.")
    time_range: TimeRange
    definition: Definition
    sql: str = Field(description="The SQL that ran, with `?` for bound values.")


class Error(BaseModel):
    error: str = Field(description="Short code: `timeout`, `busy`, `no_data_store`, `query_failed`, `unavailable`, `internal`.")
    detail: str


EXAMPLES = {
    "average per day": {"summary": "Average heart rate per local day, all users",
                        "value": {"metric": "heart_rate", "agg": "avg", "group_by": ["day"], "from": "2026-10-01", "to": "2026-10-07"}},
    "top steps": {"summary": "Five users with the most steps",
                  "value": {"metric": "steps", "agg": "sum", "group_by": ["user"], "order_by": "value", "order": "desc", "limit": 5}},
    "deep sleep": {"summary": "One user's deep sleep (seconds) per week",
                   "value": {"metric": "sleep_stage", "sleep_stage": "deep", "agg": "sum", "users": ["u0001"], "group_by": ["week"]}},
    "workouts": {"summary": "Number of runs per month",
                 "value": {"metric": "workout", "workout_type": "run", "agg": "count", "group_by": ["month"]}},
}
ERRORS = {422: {"description": "Invalid request (unknown value, `from` after `to`, a date outside 1970-01-01 to 2100-01-01, an empty or malformed `users` list, a filter that does not fit the metric)."},
          429: {"model": Error, "description": "Too many queries in flight; retry shortly."},
          502: {"model": Error, "description": "The data store rejected or failed the query."},
          503: {"model": Error, "description": "The data store is down, or the data tables do not exist yet."},
          504: {"model": Error, "description": "The query took longer than the time limit."}}


def connect():
    return trino.dbapi.connect(host=os.getenv("TRINO_HOST", "trino"), port=8080, user="api", catalog="lakehouse",
                               schema="curated", timezone="UTC", session_properties={"query_max_run_time": f"{TIMEOUT_S}s"})


@app.get("/health", summary="Is the service up", tags=["service"])
def health():
    return {"status": "ok"}


def run(sql, params, limit):
    """Runs one statement on Trino within the time limit and the concurrency cap. Returns (names, rows, n, first, last, truncated)
    or an error response. The last four columns are the same on every row: present (null when no group had rows), then the coverage."""
    rid = uuid.uuid4().hex[:8]  # logged with every failure and returned in X-Request-Id

    def fail(status, error, detail):
        return JSONResponse(status_code=status, content={"error": error, "detail": detail}, headers={"X-Request-Id": rid})

    if not slots.acquire(blocking=False):
        return fail(429, "busy", "too many queries in flight, retry shortly")
    try:
        with closing(connect()) as conn, closing(conn.cursor()) as cur:  # closing the cursor also cancels a running query
            cur.execute(sql, params)
            rows = cur.fetchall()
            names = [d[0] for d in cur.description][:-4]
    except trino.exceptions.TrinoQueryError as e:  # Trino's message stays out of the response and the log
        log.error("request %s: trino query failed: %s", rid, e.error_name)
        if e.error_name == "EXCEEDED_TIME_LIMIT":
            return fail(504, "timeout", f"query took longer than {TIMEOUT_S}s")
        if e.error_name == "TABLE_NOT_FOUND":
            return fail(503, "no_data_store", "the data tables do not exist yet")
        return fail(502, "query_failed", "the data store failed the query")
    except (requests.exceptions.RequestException, trino.exceptions.HttpError, trino.exceptions.TrinoConnectionError) as e:
        log.error("request %s: data store unreachable: %s", rid, type(e).__name__)
        return fail(503, "unavailable", "the data store is not reachable")
    finally:
        slots.release()
    _, n, first, last = rows[0][-4:]
    rows = [r[:-4] for r in rows if r[-4] is not None]
    return names, rows[:limit], n, first, last, len(rows) > limit


@app.post("/query", response_model=QueryResponse, responses=ERRORS, tags=["query"],
          summary="Run a structured query over the health data")
def query(q: Annotated[Query, Body(openapi_examples=EXAMPLES)]):
    sql, params, notes = build(q)
    out = run(sql, params, q.limit)
    if isinstance(out, JSONResponse):
        return out
    names, rows, n, first, last, truncated = out
    unit = "count" if q.agg == "count" else UNITS[q.metric]
    return jsonable_encoder({
        "status": "ok" if n else "no_data_in_range",  # "no readings in this range" is not the same as a result of zero
        "columns": [{"name": c, "unit": unit if c == "value" else None} for c in names],
        "rows": [dict(zip(names, r)) for r in rows],
        "row_count": len(rows),
        "truncated": truncated,
        "readings_used": n,
        "time_range": {"basis": "user local time", "first_reading": first, "last_reading": last},
        "definition": {"metric": q.metric, "aggregation": q.agg, "rules": notes},
        "sql": sql,
    })


@app.get("/metrics", response_model=list[MetricInfo], tags=["metrics"], summary="List the governed metrics")
def list_metrics():
    return [info(name) for name in METRICS]


@app.get("/metrics/{name}", response_model=MetricInfo, tags=["metrics"], summary="Describe one governed metric",
         responses={404: {"model": Error, "description": "No such metric."}})
def describe_metric(name: str):
    if name not in METRICS:
        return JSONResponse(status_code=404, content={"error": "not_found", "detail": f"no metric '{name}'"})
    return info(name)


@app.post("/metrics/{name}/query", response_model=MetricResponse, responses={**ERRORS, 404: {"model": Error, "description": "No such metric."}},
          tags=["metrics"], summary="Query a governed metric by name")
def query_metric(name: str, q: MetricQuery):
    if name not in METRICS:
        return JSONResponse(status_code=404, content={"error": "not_found", "detail": f"no metric '{name}'"})
    sql, params, notes = metric_sql(name, q)
    out = run(sql, params, q.limit)
    if isinstance(out, JSONResponse):
        return out
    names, rows, n, first, last, truncated = out
    unit = "count" if q.agg == "count" else METRICS[name]["unit"]
    return jsonable_encoder({
        "status": "ok" if n else "no_data_in_range",
        "metric": info(name),
        "columns": [{"name": c, "unit": unit if c == "value" else None} for c in names],
        "rows": [dict(zip(names, r)) for r in rows],
        "row_count": len(rows),
        "truncated": truncated,
        "values_used": n,
        "day_range": {"basis": "user local day", "first_day": first, "last_day": last},
        "definition": {"metric": name, "aggregation": q.agg, "rules": notes},
        "sql": sql,
    })


@app.exception_handler(Exception)
async def unexpected(_: Request, __: Exception):
    return JSONResponse(status_code=500, content={"error": "internal", "detail": "unexpected error"})
