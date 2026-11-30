"""The semantic layer: loads the governed metrics (metrics.yaml) and turns a metric query into SQL. The metric SQL comes from
a trusted file in the image; the request supplies only bound values and fixed choices, like in sql.py."""
import re
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

import yaml

from .sql import AGGS, OFFSET

_doc = yaml.safe_load((Path(__file__).parent / "metrics.yaml").read_text())
PARAMS, FRAGMENTS, METRICS = _doc["params"], _doc["fragments"], _doc["metrics"]
assert all(isinstance(v, (int, float)) for v in PARAMS.values()), "params must be numbers"
GROUPS = {  # group_by name -> SQL over the metric's `day` and `user_id`
    "user": ("user_id", "user_id"),
    "day": ("day", "day"),
    "week": ("week", "date_trunc('week', day)"),
    "month": ("month", "date_trunc('month', day)"),
}
SHOWN = {**PARAMS, "resting_pct": round(PARAMS["resting_percentile"] * 100), "awakening_min": PARAMS["awakening_s"] // 60,
         "waso_min": PARAMS["waso_s"] // 60, "efficiency_pct": round(PARAMS["efficiency"] * 100),
         "short_sleep_h": PARAMS["short_sleep_s"] // 3600, "min_recorded_h": PARAMS["min_recorded_s"] // 3600}


def shown(name):
    """The metric's description and rules as users see them: the thresholds filled in from `params`."""
    m = METRICS[name]
    return " ".join(m["description"].format(**SHOWN).split()), [r.format(**SHOWN) for r in m["rules"]]


PAD = timedelta(days=1)  # sources are read a day beyond the range: a night that ends on `from` began the evening before


def _fill(text, q):
    """Fills <<f:..>>, <<p:..>>, <<users>> and <<ev>> in order; returns (sql, bound values in the order of the ?s)."""
    text = re.sub(r"<<f:(\w+)>>", lambda m: FRAGMENTS[m.group(1)], text)
    text = re.sub(r"<<p:(\w+)>>", lambda m: repr(PARAMS[m.group(1)]), text)
    params = []

    def bind(m):
        if m.group(1) == "users":
            if not q.users:
                return ""
            params.extend(q.users)
            return f"AND user_id IN ({','.join('?' * len(q.users))})"
        out = []
        if q.from_:  # event_ts bounds only let Iceberg prune partitions; the exact range is applied to `day` at the end
            out.append("AND event_ts >= ?")
            params.append((datetime.combine(q.from_, time.min) - OFFSET - PAD).replace(tzinfo=timezone.utc))
        if q.to:
            out.append("AND event_ts < ?")
            params.append((datetime.combine(q.to + timedelta(days=1), time.min) + OFFSET + PAD).replace(tzinfo=timezone.utc))
        return " ".join(out)

    return re.sub(r"<<(users|ev)>>", bind, text), params


def build(name, q):
    """Returns (sql, params, rules applied). `q` is the validated MetricQuery."""
    m = METRICS[name]
    inner, params = _fill(m["sql"], q)
    conds, dparams = [], []
    if q.from_:
        conds.append("day >= ?")
        dparams.append(q.from_)
    if q.to:
        conds.append("day <= ?")
        dparams.append(q.to)
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    gcols = [GROUPS[g] for g in q.group_by]
    names = [n for n, _ in gcols]
    select = ", ".join([f"{e} AS {n}" for n, e in gcols] + [f"{AGGS[q.agg]} AS value", "1 AS present"])
    agg = f"SELECT {select} FROM f" + (" GROUP BY " + ", ".join(str(i + 1) for i in range(len(gcols))) if gcols else "")
    order = "value" if q.order_by == "value" else ", ".join(names) or "1"
    # same shape as sql.build: the last four columns are present, then the coverage (how many user-days, first, last)
    sql = (f"WITH g AS ({inner}), f AS (SELECT *, value AS v FROM g {where}), agg AS ({agg}), "
           "cov AS (SELECT count(*) AS n, min(day) AS first_day, max(day) AS last_day FROM f) "
           f"SELECT {', '.join('agg.' + c for c in names + ['value', 'present'])}, cov.n, cov.first_day, cov.last_day "
           f"FROM cov LEFT JOIN agg ON TRUE ORDER BY {order} {q.order.upper()} LIMIT {q.limit + 1}")
    return sql, params + dparams, shown(name)[1] + [f"metric `{name}`: {m['grain']}"]
