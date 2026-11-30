#!/usr/bin/env python3
"""Self-check: determinism, contract validity (ODCS), plausibility rules. Run: python generator/test_generate.py
Needs `jsonschema` and `pyyaml` (test only)."""
import json
import re
import subprocess
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import yaml
from jsonschema import Draft201909Validator

ROOT = Path(__file__).resolve().parent.parent
GEN = ROOT / "generator" / "generate.py"
CONTRACT = yaml.safe_load((ROOT / "contracts" / "health_events.odcs.yaml").read_text())
ODCS_SCHEMA = json.loads((ROOT / "contracts" / "vendor" / "odcs-json-schema-v3.2.0.json").read_text())
OBJECTS = {o["name"]: o for o in CONTRACT["schema"]}
LABELS = {"health", "pseudonymous-id", "quasi-identifier", "internal"}


def unlabelled(props, path=""):
    """Every property, nested ones included, must carry a known classification."""
    bad = []
    for p in props:
        if p.get("classification") not in LABELS:
            bad.append(f"{path}{p['name']}")
        bad += unlabelled(p.get("properties", []), f"{path}{p['name']}.")
    return bad


def check_props(props, data, path):
    """Minimal ODCS checker: required, logicalType, enum, min/max/pattern/maxProperties, no unknown keys."""
    errs = []
    unknown = set(data) - {p["name"] for p in props}
    if unknown:
        errs.append(f"{path}: unknown keys {sorted(unknown)}")
    for p in props:
        name, v, o = p["name"], data.get(p["name"]), p.get("logicalTypeOptions", {})
        here = f"{path}.{name}"
        if v is None:
            if p.get("required"):
                errs.append(f"{here}: missing")
            continue
        lt = p["logicalType"]
        ok = {"string": isinstance(v, str), "integer": isinstance(v, int) and not isinstance(v, bool),
              "object": isinstance(v, dict), "timestamp": isinstance(v, str) and bool(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", v))}[lt]
        if not ok:
            errs.append(f"{here}: not a {lt}: {v!r}")
            continue
        if "enum" in p and v not in [e["value"] for e in p["enum"]]:
            errs.append(f"{here}: {v!r} not in enum")
        if lt == "integer" and not o.get("minimum", v) <= v <= o.get("maximum", v):
            errs.append(f"{here}: {v} out of range")
        if "pattern" in o and not re.fullmatch(o["pattern"], v):
            errs.append(f"{here}: {v!r} does not match pattern")
        if lt == "object":
            if "maxProperties" in o and len(v) > o["maxProperties"]:
                errs.append(f"{here}: too many properties")
            errs += check_props(p.get("properties", []), v, here)
    return errs


def check_event(e):
    obj = OBJECTS.get(e.get("metric"))
    return [f"unknown metric {e.get('metric')!r}"] if obj is None else check_props(obj["properties"], e, e["metric"])


def load_generator():
    import importlib.util
    spec = importlib.util.spec_from_file_location("contract_generate", ROOT / "contracts" / "generate.py")
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    return gen


def generated_files_are_current():
    """The table definitions and the Flink job are generated from the contract: they must not be stale."""
    gen = load_generator()
    stale = [str(p.relative_to(ROOT)) for p, text in gen.render().items() if not p.exists() or p.read_text() != text]
    assert not stale, f"generated from the contract but out of date: {stale}. Run scripts/generate-from-contract.sh"


def every_column_is_classified():
    """Every column of every generated table carries its classification as a column comment (so it can be read back)."""
    gen = load_generator()
    for path in (gen.OUT["raw"], gen.OUT["curated"]):
        inside = False
        for line in path.read_text().splitlines():
            if line.startswith("CREATE TABLE"):
                inside = True
            elif line.startswith(")"):
                inside = False
            elif inside:
                assert "COMMENT 'classification=" in line, f"{path.name}: column without a classification comment: {line.strip()}"
                label = line.split("classification=")[1].split("'")[0]
                assert label in LABELS, f"{path.name}: unknown classification {label!r}"


def run(seed, violations=1):
    # window spans the DST change on 2026-10-25
    cmd = [sys.executable, str(GEN), "--users", "12", "--days", "5", "--start", "2026-10-22", "--seed", str(seed),
           "--violations", str(violations), "--out", "-"]
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout


def check():
    raw = run(1)
    assert raw == run(1), "same seed must give identical output"
    assert raw != run(2), "different seed must differ"
    events = [json.loads(line) for line in raw.splitlines()]
    assert len(events) > 1000

    # a new person next to the existing ones: user 5 generated alone (--first-user 5) is exactly user 5 of the full run
    alone = subprocess.run([sys.executable, str(GEN), "--users", "1", "--first-user", "5", "--days", "5", "--start", "2026-10-22",
                            "--seed", "1", "--out", "-"], capture_output=True, text=True, check=True).stdout
    assert alone == "".join(line + "\n" for line in raw.splitlines() if '"user_id":"u0005"' in line), \
        "--first-user must give the same events as that user in a full run"
    assert 'u0005' in alone and 'u0004' not in alone and 'u0006' not in alone

    generated_files_are_current()
    every_column_is_classified()
    odcs_errs = sorted(Draft201909Validator(ODCS_SCHEMA).iter_errors(CONTRACT), key=str)
    assert not odcs_errs, f"contract is not valid ODCS v3.2.0: {odcs_errs[0].message}"
    missing = [f"{o['name']}.{b}" for o in OBJECTS.values() for b in unlabelled(o["properties"])]
    assert not missing, f"properties without a classification label: {missing}"
    for e in events:
        errs = check_event(e)
        assert not errs, f"contract violation {errs[0]}: {e}"
    hr = [e for e in events if e["metric"] == "heart_rate"]
    assert any(e["quality"] == "ok" and not 30 <= e["value"] <= 220 for e in hr), "expected unflagged artefacts"
    assert any(e["quality"] == "suspect" for e in hr), "expected device-flagged artefacts"
    for o in OBJECTS.values():  # rules the processor will read: flag + action, SQL rules carry their predicate
        for q in o.get("quality", []):
            cp = {c["property"]: c["value"] for c in q.get("customProperties", [])}
            if "cleanAction" in cp:
                assert "dqFlag" in cp and cp["cleanAction"] in {"quarantine", "correct", "set_null", "drop_later_copies", "flag_only"}, q["id"]
                if cp["cleanAction"] == "correct":
                    assert isinstance(cp.get("set"), dict) and cp["set"] and "predicate" in cp, q["id"]
            if "predicate" in cp:
                assert load_generator().to_trino(cp["predicate"]) in q["query"], q["id"]  # query = predicate in Trino SQL
    assert [e["ingest_ts"] for e in events] == sorted(e["ingest_ts"] for e in events), "must be ordered by ingest_ts"
    assert all(e["ingest_ts"] > e["event_ts"] for e in events)

    seen, dups = set(), 0
    for e in events:
        dups += e["event_id"] in seen
        seen.add(e["event_id"])
    assert dups > 0, "expected injected duplicates"
    assert any(e["ingest_ts"][:13] > e["event_ts"][:13] for e in events), "expected late arrivals"
    assert {e["tz_offset_min"] for e in events} >= {60, 120}, "expected a DST offset change"

    ts = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")
    # the consistency rules of the contract are broken on purpose, in schema-valid ways (--violations): the same events
    # exist with and without them, the clean run is the truth the schedule checks use, the default run has the violations
    clean = [json.loads(line) for line in run(1, 0).splitlines()]
    assert {e["event_id"] for e in events} == {e["event_id"] for e in clean}, "violations must not change which events exist"
    broken = {"duration": 0, "interval": 0, "swapped": 0}
    heavy = [json.loads(line) for line in run(1, 8).splitlines()]  # a small data set: raise the rate to see every kind
    for e in heavy:
        errs = check_event(e)
        assert not errs, f"violations must stay schema-valid {errs[0]}: {e}"
    for e in {e["event_id"]: e for e in heavy}.values():
        if e["metric"] in ("sleep_stage", "workout"):
            d = (ts(e["attrs"]["end_ts"]) - ts(e["event_ts"])).total_seconds()
            broken["interval"] += d <= 0
            broken["duration"] += d > 0 and e["value"] != d
        broken["swapped"] += e["metric"] == "workout" and e["attrs"]["max_hr"] < e["attrs"]["avg_hr"]
    assert all(broken.values()), f"expected every kind of violation: {broken}"
    uniq = {e["event_id"]: e for e in clean}.values()
    for e in uniq:  # contract rules typed `text`: value is the duration; max_hr >= avg_hr
        if e["metric"] in ("sleep_stage", "workout"):
            assert e["value"] == (ts(e["attrs"]["end_ts"]) - ts(e["event_ts"])).total_seconds() > 0, e
        if e["metric"] == "workout":
            assert e["attrs"]["max_hr"] >= e["attrs"]["avg_hr"], e
    sleep, work, steps = defaultdict(list), defaultdict(list), defaultdict(list)
    for e in uniq:
        if e["metric"] == "sleep_stage":
            sleep[e["user_id"]].append((e["event_ts"], e["attrs"]["end_ts"], e["attrs"]["session_id"]))
        elif e["metric"] == "workout":
            work[e["user_id"]].append((e["event_ts"], e["attrs"]["end_ts"]))
        elif e["metric"] == "steps":
            steps[e["user_id"]].append(e["event_ts"])

    for u, segs in sleep.items():
        segs.sort()
        for (s1, e1, sid1), (s2, e2, sid2) in zip(segs, segs[1:]):
            assert e1 <= s2, f"{u}: overlapping sleep segments"
            if sid1 == sid2:
                assert e1 == s2, f"{u}: gap inside a sleep session"
    for u, ws in work.items():
        ws.sort()
        assert all(s < e for s, e in ws), "workout end must follow start"
        assert all(e1 <= s2 for (_, e1), (s2, _) in zip(ws, ws[1:])), f"{u}: overlapping workouts"
        assert all(s >= e1 or e <= s1 for (s1, e1) in ws for (s, e, _) in sleep[u]), f"{u}: workout during sleep"
    for u, ts in steps.items():
        assert not any(s <= t < e for t in ts for s, e, _ in sleep[u]), f"{u}: steps while asleep"
    print(f"ok: {len(events)} events, {dups} duplicates")


if __name__ == "__main__":
    check()
