"""Turns a validated structured query into SQL. Every identifier comes from a fixed list; every value is bound."""
from datetime import date, datetime, time, timedelta

UNITS = {"heart_rate": "bpm", "steps": "count", "sleep_stage": "s", "workout": "s"}
AGGS = {  # name -> SQL over the (cast) value
    "avg": "avg(CAST(value AS double))", "min": "min(value)", "max": "max(value)", "sum": "sum(value)",
    "count": "count(*)", "p50": "approx_percentile(CAST(value AS double), 0.5)",
    "p95": "approx_percentile(CAST(value AS double), 0.95)",
}
# Local time of an event = its UTC time plus the offset the device reported (contract: tz_offset_min, east positive).
# The session runs in UTC, so the cast keeps the UTC wall clock.
LOCAL = "date_add('minute', tz_offset_min, CAST(event_ts AS timestamp(6)))"
GROUPS = {
    "user": ("user_id", "user_id"),
    "day": ("day", "CAST(date_trunc('day', local_ts) AS date)"),
    "week": ("week", "CAST(date_trunc('week', local_ts) AS date)"),
    "month": ("month", "CAST(date_trunc('month', local_ts) AS date)"),
}


def build(q):
    """Returns (main_sql, coverage_sql, params, definition). `q` is the validated request model."""
    conds, params, notes = [], [], ["each event counted once (first copy kept)"]
    if q.users:
        conds.append(f"user_id IN ({','.join('?' * len(q.users))})")
        params += q.users
    if q.from_:
        conds.append(f"{LOCAL} >= ?")
        params.append(datetime.combine(q.from_, time.min))
    if q.to:
        conds.append(f"{LOCAL} < ?")
        params.append(datetime.combine(q.to + timedelta(days=1), time.min))
    if q.workout_type:
        conds.append("attrs.type = ?")
        params.append(q.workout_type)
    if q.sleep_stage:
        conds.append("attrs.stage = ?")
        params.append(q.sleep_stage)
    if not q.include_suspect:
        conds.append("quality = 'ok'")
        notes.append("readings flagged suspect excluded")
        if q.metric == "heart_rate":  # contract rule hr_out_of_range; moves to the curated layer
            conds.append("value BETWEEN 30 AND 220")
            notes.append("heart rate outside 30-220 bpm excluded")
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    base = (f"WITH dedup AS (SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY ingest_ts) AS rn "
            f"FROM lakehouse.raw.{q.metric} {where}), "
            f"base AS (SELECT *, {LOCAL} AS local_ts FROM dedup WHERE rn = 1) ")
    gcols = [GROUPS[g] for g in q.group_by]
    select = ", ".join([f"{expr} AS {name}" for name, expr in gcols] + [f"{AGGS[q.agg]} AS value"])
    sql = base + f"SELECT {select} FROM base"
    if gcols:
        sql += " GROUP BY " + ", ".join(str(i + 1) for i in range(len(gcols)))
    order = "value" if q.order_by == "value" else ", ".join(str(i + 1) for i in range(len(gcols))) or "1"
    sql += f" ORDER BY {order} {q.order.upper()} LIMIT {q.limit + 1}"
    coverage = base + "SELECT count(*), min(local_ts), max(local_ts) FROM base"
    return sql, coverage, params, notes
