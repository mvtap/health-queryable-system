#!/usr/bin/env python3
"""Turns the data contract into the artefacts that depend on it: the raw and curated table definitions (Trino DDL)
and the Flink job that builds the curated layer. Needs PyYAML. Run via scripts/generate-from-contract.sh.

What it reads from the contract: the columns of each object, and the quality rules that carry cleaning metadata
(`dqFlag`, `cleanAction`, `predicate`, `lateAfterSeconds`). `cleanAction` is one of: `quarantine` (the row goes
to the quarantine table instead of the curated one), `set_null` (the row stays, the corrected value is null),
`correct` (the row stays; the columns named in `set` get the given expressions, computed from the same row),
`drop_later_copies` (keep the first copy of an event), `flag_only` (only add the flag). Rules without that metadata
are documentation only and are not applied."""
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
CONTRACT = ROOT / "contracts" / "health_events.odcs.yaml"
OUT = {"raw": ROOT / "components/schema/raw-tables.sql", "curated": ROOT / "components/schema/curated-tables.sql",
       "job": ROOT / "components/flink/curated-job.sql"}
TRINO = {"string": "varchar", "integer": "integer", "timestamp": "timestamp(6) with time zone"}
SRC = {"string": "STRING", "integer": "INT", "timestamp": "TIMESTAMP_LTZ(3)"}
OUTT = {"string": "STRING", "integer": "INT", "timestamp": "TIMESTAMP_LTZ(6)"}
HEADER = ("-- GENERATED from contracts/health_events.odcs.yaml (version {v}) by contracts/generate.py. Do not edit:\n"
          "-- change the contract, run scripts/generate-from-contract.sh, commit both.\n")


def to_flink(pred):
    """Predicates are portable SQL plus SECONDS_BETWEEN(a, b); this renders it for Flink."""
    return re.sub(r"SECONDS_BETWEEN\(([^,]+),\s*([^)]+)\)", r"TIMESTAMPDIFF(SECOND, \1, \2)", pred)


def to_trino(pred):
    """The same predicate rendered for Trino (the contract's monitoring queries are Trino SQL)."""
    return re.sub(r"SECONDS_BETWEEN\(([^,]+),\s*([^)]+)\)", r"date_diff('second', \1, \2)", pred)


def q(name):
    return f"`{name}`"


def rules(obj):
    """The cleaning rules of an object as dicts: id, flag, action, plus their parameters."""
    out = []
    for r in obj.get("quality", []):
        cp = {c["property"]: c["value"] for c in r.get("customProperties", [])}
        if "cleanAction" in cp:
            out.append({"id": r["id"], "flag": cp["dqFlag"], "action": cp["cleanAction"], **cp})
    return out


def trino_cols(props):
    cols = []
    for p in props:
        if p["logicalType"] == "object":
            inner = ", ".join(f"{a['name']} {TRINO[a['logicalType']]}" for a in p.get("properties", []))
            cols.append(f"{p['name']} row({inner})" if inner else None)
        else:
            cols.append(f"{p['name']} {TRINO[p['logicalType']]}")
    return [c for c in cols if c]


def raw_sql(c):
    out = [HEADER.format(v=c["version"]) + "-- Raw layer: one table per metric, as received. Partitioned by day of ARRIVAL (ingest_ts): raw is\n"
           "-- append-only, so a late event lands in today's partition and past partitions never change again.\n"]
    for o in c["schema"]:
        cols = ",\n  ".join(trino_cols(o["properties"]))
        out.append(f"CREATE TABLE IF NOT EXISTS lakehouse.raw.{o['name']} (\n  {cols}\n) WITH (partitioning = ARRAY['day(ingest_ts)']);\n")
    return "\n".join(out)


def curated_columns(o):
    """Curated column list in table order: (name, trino type) pairs; attrs last."""
    cols = []
    for p in o["properties"]:
        if p["logicalType"] == "object":
            continue
        if p["name"] == "tz_offset_min":
            cols += [("tz_offset_min", "integer"), ("local_ts", "timestamp(6)")]
        elif p["name"] == "value":
            cols += [("value_raw", "integer"), ("value_clean", "integer")]
        else:
            cols.append((p["name"], TRINO[p["logicalType"]]))
    cols.append(("dq_flags", "array(varchar)"))
    for p in o["properties"]:
        if p["logicalType"] == "object" and p.get("properties"):
            inner = ", ".join(f"{a['name']} {TRINO[a['logicalType']]}" for a in p["properties"])
            cols.append(("attrs", f"row({inner})"))
    return cols


def curated_sql(c):
    out = [HEADER.format(v=c["version"]) + "-- Curated layer: validated and cleaned by the contract's quality rules. value_raw is what arrived,\n"
           "-- value_clean the corrected value, dq_flags the rules that fired. Partitioned by day of the event (local_ts is\n"
           "-- event time plus the device's reported offset). Quarantine has the same columns: rows a `quarantine` rule\n"
           "-- rejected, with the rules that fired; the raw layer keeps them too.\n"]
    for ns in ("curated", "quarantine"):
        for o in c["schema"]:
            if ns == "quarantine" and not any(r["action"] == "quarantine" for r in rules(o)):
                continue
            cols = ",\n  ".join(f"{n} {t}" for n, t in curated_columns(o))
            out.append(f"CREATE TABLE IF NOT EXISTS lakehouse.{ns}.{o['name']} (\n  {cols}\n) WITH (partitioning = ARRAY['day(event_ts)']);\n")
    return "\n".join(out)


def source_attrs(c):
    fields = {}
    for o in c["schema"]:
        for p in o["properties"]:
            for a in p.get("properties", []) if p["logicalType"] == "object" else []:
                if fields.setdefault(a["name"], a["logicalType"]) != a["logicalType"]:
                    sys.exit(f"attrs field {a['name']} has different types in different objects")
    return fields


def insert_for(o):
    """Returns the dedup view and the two INSERTs of an object: into curated, and into quarantine (None if no rule
    quarantines)."""
    m, rs = o["name"], rules(o)
    props = {p["name"]: p for p in o["properties"]}
    flags, nulls, rejects = [], [], []
    value_fixes, attr_fixes = [], {}  # (predicate, expression) for `value`; field -> [(predicate, expression)] for attrs
    fix = lambda e: re.sub(r"\bvalue\b", q("value"), to_flink(e))
    for r in rs:
        if r["action"] in ("set_null", "quarantine"):
            if "predicate" not in r:
                sys.exit(f"rule {r['id']}: {r['action']} needs a predicate")
            expr = re.sub(r"\bvalue\b", q("value"), to_flink(r["predicate"]))
            flags.append((r["flag"], expr))
            (nulls if r["action"] == "set_null" else rejects).append(f"({expr})")
        elif r["action"] == "correct":
            if "predicate" not in r or not isinstance(r.get("set"), dict):
                sys.exit(f"rule {r['id']}: correct needs a predicate and a `set` mapping")
            pred = fix(r["predicate"])
            flags.append((r["flag"], pred))
            for target, expr in r["set"].items():
                if target == "value":
                    value_fixes.append((pred, fix(expr)))
                elif target.startswith("attrs."):
                    attr_fixes.setdefault(target[6:], []).append((pred, fix(expr)))
                else:
                    sys.exit(f"rule {r['id']}: cannot correct {target}")
        elif r["action"] == "flag_only":
            if "lateAfterSeconds" not in r:
                sys.exit(f"rule {r['id']}: flag_only is only understood for lateAfterSeconds")
            flags.append((r["flag"], f"TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > {r['lateAfterSeconds']}"))
        elif r["action"] != "drop_later_copies":
            sys.exit(f"rule {r['id']}: unknown cleanAction {r['action']}")
    flag_arr = ("ARRAY_REMOVE(ARRAY[" + ", ".join(f"IF({e}, '{f}', CAST(NULL AS STRING))" for f, e in flags)
                + "], CAST(NULL AS STRING))") if flags else "CAST(ARRAY[] AS ARRAY<STRING>)"
    whens = ([f"WHEN {' OR '.join(nulls)} THEN CAST(NULL AS INT)"] if nulls else []) + [f"WHEN {p} THEN {e}" for p, e in value_fixes]
    clean = f"CASE {' '.join(whens)} ELSE {q('value')} END" if whens else q("value")
    base = ["schema_version", "event_id", "user_id", "device_id", "metric", "event_ts", "tz_offset_min", "value", "unit",
            "quality", "ingest_ts"]
    has_attrs = "attrs" in props and props["attrs"].get("properties")
    first = (f"CREATE TEMPORARY VIEW {m}_first AS\nSELECT {', '.join(q(n) for n in base)}{', attrs' if has_attrs else ''}, PROCTIME() AS proc2\n"
             f"FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc ASC) AS rn FROM events WHERE metric = '{m}')\nWHERE rn = 1;\n")

    def select(clean_expr, corrected):
        sel = []
        for n, _ in curated_columns(o):
            if n == "local_ts":
                sel.append("TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6)))")
            elif n == "value_raw":
                sel.append(q("value"))
            elif n == "value_clean":
                sel.append(clean_expr)
            elif n == "dq_flags":
                sel.append(flag_arr)
            elif n == "attrs":
                inner = props["attrs"]["properties"]
                def field(a):
                    ref = f"attrs.{q(a['name'])}"
                    fixes = attr_fixes.get(a["name"], []) if corrected else []
                    if fixes:
                        ref = f"CASE {' '.join(f'WHEN {p} THEN {e}' for p, e in fixes)} ELSE {ref} END"
                    return ref if a["logicalType"] != "timestamp" else f"CAST({ref} AS TIMESTAMP_LTZ(6))"
                row = ", ".join(field(a) for a in inner)
                typ = ", ".join(f"{q(a['name'])} {OUTT[a['logicalType']]}" for a in inner)
                sel.append(f"CAST(ROW({row}) AS ROW<{typ}>)")
            elif props[n]["logicalType"] == "timestamp":
                sel.append(f"CAST({n} AS TIMESTAMP_LTZ(6))")
            else:
                sel.append(q(n) if n in ("value", "type") else n)
        return ",\n  ".join(sel)

    reject = f"COALESCE({' OR '.join(rejects)}, FALSE)" if rejects else "FALSE"
    curated = f"INSERT INTO lakehouse.curated.{m}\nSELECT\n  {select(clean, True)}\nFROM {m}_first\nWHERE NOT {reject}"
    quarantine = (f"INSERT INTO lakehouse.quarantine.{m}\nSELECT\n  {select('CAST(NULL AS INT)', False)}\nFROM {m}_first\nWHERE {reject}"
                  if rejects else None)
    return first, curated, quarantine


def job_sql(c):
    attrs = ", ".join(f"{q(n)} {SRC[t]}" for n, t in source_attrs(c).items())
    env = [p for p in c["schema"][0]["properties"] if p["logicalType"] != "object"]
    cols = ", ".join(f"{q(p['name'])} {SRC[p['logicalType']]}" for p in env)
    views, inserts = [], []
    for o in c["schema"]:
        v, i, qr = insert_for(o)
        views.append(v)
        inserts += [i] + ([qr] if qr else [])
    return (HEADER.format(v=c["version"]) + """-- Flink job: Kafka topic -> curated Iceberg tables. Per metric: keep the first copy of each event_id, apply the
-- contract's cleaning rules, add the flags. Rows a `quarantine` rule rejects go to the quarantine tables instead.
-- ${...} are filled in from the environment by submit.sh.
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'curate-health-events';
-- Iceberg commits on each checkpoint, so this is the micro-batch interval of the curated layer (5-minute limit).
SET 'execution.checkpointing.interval' = '${CURATE_COMMIT_INTERVAL}';
SET 'table.exec.state.ttl' = '7 d';
SET 'parallelism.default' = '2';

CREATE CATALOG lakehouse WITH (
  'type' = 'iceberg', 'catalog-type' = 'rest', 'uri' = 'http://polaris:8181/api/catalog',
  'warehouse' = '${POLARIS_CATALOG}', 'credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
  'scope' = 'PRINCIPAL_ROLE:ALL', 'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://seaweedfs:8333', 's3.path-style-access' = 'true',
  's3.access-key-id' = '${S3_ACCESS_KEY}', 's3.secret-access-key' = '${S3_SECRET_KEY}', 'client.region' = 'us-east-1'
);

CREATE TEMPORARY TABLE events (
  """ + cols + f""",
  attrs ROW<{attrs}>, proc AS PROCTIME()
) WITH (
  'connector' = 'kafka', 'topic' = '${{KAFKA_TOPIC}}', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-curate', 'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601'
);

""" + "\n".join(views) + "\nEXECUTE STATEMENT SET\nBEGIN\n" + ";\n\n".join(inserts) + ";\nEND;\n")


def render():
    c = yaml.safe_load(CONTRACT.read_text())
    return {OUT["raw"]: raw_sql(c), OUT["curated"]: curated_sql(c), OUT["job"]: job_sql(c)}


if __name__ == "__main__":
    for path, text in render().items():
        path.write_text(text)
        print("wrote", path.relative_to(ROOT))
