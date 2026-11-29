"""Query endpoint (Bonus 1, ADR 0003): structured filters in, JSON rows out. Read-only: it only ever builds SELECTs."""
import logging
import os
from datetime import date
from typing import Annotated, Any, Literal

import trino
from fastapi import Body, FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .sql import AGGS, GROUPS, UNITS, build

log = logging.getLogger("uvicorn.error")
TIMEOUT_S = int(os.getenv("QUERY_TIMEOUT_S", "20"))
MAX_ROWS = int(os.getenv("MAX_ROWS", "1000"))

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
    users: list[str] | None = Field(default=None, max_length=1000, examples=[["u0001", "u0002"]],
                                    description="Only these users (pseudonymous ids like `u0042`). Omit for all users.")
    from_: date | None = Field(default=None, alias="from", examples=["2026-10-01"],
                               description="First local day, inclusive. Omit for no lower bound.")
    to: date | None = Field(default=None, examples=["2026-10-31"],
                            description="Last local day, inclusive. Omit for no upper bound.")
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
    error: str = Field(description="Short code: `timeout`, `no_data_store`, `query_failed`, `unavailable`, `internal`.")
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
ERRORS = {422: {"description": "Invalid request (unknown value, `from` after `to`, a filter that does not fit the metric)."},
          502: {"model": Error, "description": "The data store rejected the query."},
          503: {"model": Error, "description": "The data store is down, or the data tables do not exist yet."},
          504: {"model": Error, "description": "The query took longer than the time limit."}}


def connect():
    return trino.dbapi.connect(host=os.getenv("TRINO_HOST", "trino"), port=8080, user="api", catalog="lakehouse",
                               schema="curated", timezone="UTC", session_properties={"query_max_run_time": f"{TIMEOUT_S}s"})


@app.get("/health", summary="Is the service up", tags=["service"])
def health():
    return {"status": "ok"}


@app.post("/query", response_model=QueryResponse, responses=ERRORS, tags=["query"],
          summary="Run a structured query over the health data")
def query(q: Annotated[Query, Body(openapi_examples=EXAMPLES)]):
    sql, coverage_sql, params, notes = build(q)
    try:
        conn = connect()
        cur = conn.cursor()
        cur.execute(coverage_sql, params)
        n, first, last = cur.fetchone()
        cur.execute(sql, params)
        rows = cur.fetchall()
    except trino.exceptions.TrinoUserError as e:
        if e.error_name == "EXCEEDED_TIME_LIMIT":
            return JSONResponse(status_code=504, content={"error": "timeout", "detail": f"query took longer than {TIMEOUT_S}s"})
        if e.error_name == "TABLE_NOT_FOUND":
            return JSONResponse(status_code=503, content={"error": "no_data_store", "detail": "the data tables do not exist yet"})
        log.error("trino rejected the query: %s | %s", e.error_name, e.message)  # details stay in the log, not the response
        return JSONResponse(status_code=502, content={"error": "query_failed", "detail": "the data store rejected the query"})
    except Exception:  # connection problems and the like: never leak internals
        log.exception("data store unreachable or unexpected failure")
        return JSONResponse(status_code=503, content={"error": "unavailable", "detail": "the data store is not reachable"})
    truncated = len(rows) > q.limit
    names = [d[0] for d in cur.description]
    unit = "count" if q.agg == "count" else UNITS[q.metric]
    return jsonable_encoder({
        "status": "ok" if n else "no_data_in_range",  # "no readings in this range" is not the same as a result of zero
        "columns": [{"name": c, "unit": unit if c == "value" else None} for c in names],
        "rows": [dict(zip(names, r)) for r in rows[: q.limit]],
        "row_count": min(len(rows), q.limit),
        "truncated": truncated,
        "readings_used": n,
        "time_range": {"basis": "user local time", "first_reading": first, "last_reading": last},
        "definition": {"metric": q.metric, "aggregation": q.agg, "rules": notes},
        "sql": sql,
    })


@app.exception_handler(Exception)
async def unexpected(_: Request, __: Exception):
    return JSONResponse(status_code=500, content={"error": "internal", "detail": "unexpected error"})
