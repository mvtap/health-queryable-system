"""Turns a validated structured query into SQL over the curated and quarantine tables. Every identifier comes from a
fixed list; every value is bound. The quality rules were already applied when the curated layer was built (from the
contract): curated holds only valid readings, with errors that follow from the row corrected. Rows no rule could fix are
in the quarantine tables, which have the same columns. The raw layer is not offered: it is as received (copies, no
corrected value), for engineers, through the query engine."""
from datetime import datetime, time, timedelta, timezone

UNITS = {"heart_rate": "bpm", "steps": "count", "sleep_stage": "s", "workout": "s"}
AGGS = {  # name -> SQL over the chosen value `v`
    "avg": "avg(CAST(v AS double))", "min": "min(v)", "max": "max(v)", "sum": "sum(v)",
    "count": "count(*)", "p50": "approx_percentile(CAST(v AS double), 0.5)",
    "p95": "approx_percentile(CAST(v AS double), 0.95)",
}
OFFSET = timedelta(hours=14)  # the largest UTC offset: local_ts - event_ts is never beyond this
GROUPS = {
    "user": ("user_id", "user_id"),
    "day": ("day", "CAST(date_trunc('day', local_ts) AS date)"),
    "week": ("week", "CAST(date_trunc('week', local_ts) AS date)"),
    "month": ("month", "CAST(date_trunc('month', local_ts) AS date)"),
    "reason": ("reason", "COALESCE(reason, 'none')"),  # one row per rule that fired; a row with several counts under each
}


def build(q):
    """Returns (sql, params, rules applied). `q` is the validated request model."""
    conds, params = [], []
    if q.users:
        conds.append(f"user_id IN ({','.join('?' * len(q.users))})")
        params += q.users
    if q.from_:
        start = datetime.combine(q.from_, time.min)
        conds += ["local_ts >= ?", "event_ts >= ?"]  # event_ts bounds let Iceberg prune day(event_ts) partitions
        params += [start, (start - OFFSET).replace(tzinfo=timezone.utc)]
    if q.to:
        end = datetime.combine(q.to + timedelta(days=1), time.min)
        conds += ["local_ts < ?", "event_ts < ?"]
        params += [end, (end + OFFSET).replace(tzinfo=timezone.utc)]
    if q.workout_type:
        conds.append("attrs.type = ?")
        params.append(q.workout_type)
    if q.sleep_stage:
        conds.append("attrs.stage = ?")
        params.append(q.sleep_stage)
    m = q.metric
    if q.layer == "curated":
        source, value = f"lakehouse.curated.{m}", "value_clean"
        notes = ["curated layer: each event once, only readings that passed the contract's quality rules, errors that follow "
                 "from the row corrected (flagged in dq_flags)"]
    elif q.layer == "quarantine":
        source, value = f"lakehouse.quarantine.{m}", "value_raw"
        notes = ["quarantine layer: readings no rule could fix, values as received, the reasons in dq_flags"]
    else:
        source = f"(SELECT * FROM lakehouse.curated.{m} UNION ALL SELECT * FROM lakehouse.quarantine.{m})"
        value = "COALESCE(value_clean, value_raw)"  # corrected where curated, as received where quarantined
        notes = ["curated and quarantine together: corrected values where there are any, as received for quarantined readings"]
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    base = f"WITH base AS (SELECT *, {value} AS v FROM {source} {where}) "
    gcols = [GROUPS[g] for g in q.group_by]
    names = [n for n, _ in gcols]
    select = ", ".join([f"{expr} AS {name}" for name, expr in gcols] + [f"{AGGS[q.agg]} AS value", "1 AS present"])
    agg = f"SELECT {select} FROM base" + (" LEFT JOIN UNNEST(dq_flags) AS u(reason) ON TRUE" if "reason" in q.group_by else "")
    if gcols:
        agg += " GROUP BY " + ", ".join(str(i + 1) for i in range(len(gcols)))
    # One statement, so the rows and the coverage (count, first, last) come from the same snapshot and share one time limit.
    # Coverage is taken from `base` (readings, not one row per reason); the LEFT JOIN keeps it when no group has rows
    # (then `present` is null and the caller drops that row).
    order = "value" if q.order_by == "value" else ", ".join(names) or "1"
    sql = (base + f", agg AS ({agg}), cov AS (SELECT count(*) AS n, min(local_ts) AS first_ts, max(local_ts) AS last_ts FROM base) "
           f"SELECT {', '.join('agg.' + c for c in names + ['value', 'present'])}, cov.n, cov.first_ts, cov.last_ts "
           f"FROM cov LEFT JOIN agg ON TRUE ORDER BY {order} {q.order.upper()} LIMIT {q.limit + 1}")
    if "reason" in q.group_by:
        notes.append("grouped by reason: a reading with several reasons is counted under each; none means no rule fired")
    return sql, params, notes
