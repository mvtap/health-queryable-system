#!/usr/bin/env python3
"""Seeded synthetic wearable events -> NDJSON ordered by ingest_ts (contracts/health_event.v1).

Same --seed => identical output. Stdlib only.
ponytail: whole output held in memory (~1M events is fine); stream by day if volume grows.
ponytail: no timezone travel; each user stays in one European timezone.
ponytail: device-off is charging windows + whole days only; no loose-strap dropout bursts.
All rates below are simulation parameters, not published population statistics.
"""
import argparse
import bisect
import hashlib
import json
import math
import random
import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

UTC = timezone.utc
MIN = timedelta(minutes=1)
TZS = ["Europe/Lisbon", "Europe/Berlin", "Europe/London"]  # all change DST on the same Sunday in Oct

# name: (weight, resting HR mean, sd, daily steps mean, workouts/week, age lo, age hi)
PERSONAS = {
    "athlete": (0.10, 46, 3, 13000, 5.5, 20, 45),
    "active": (0.30, 57, 3, 10500, 3.5, 20, 55),
    "average": (0.35, 66, 4, 7500, 2.0, 22, 64),
    "sedentary": (0.15, 75, 4, 4000, 0.5, 25, 64),
    "older": (0.10, 69, 4, 5000, 1.5, 65, 78),
}
# type: (min dur, max dur, intensity lo, hi, steps/min, km/h, kcal/min)
WORKOUTS = {
    "walk": (30, 60, 0.40, 0.55, 105, 5, 4.5),
    "run": (25, 60, 0.70, 0.85, 165, 10, 11),
    "cycle": (30, 90, 0.60, 0.75, 10, 20, 8),
    "strength": (30, 60, 0.50, 0.65, 10, 0, 6),
    "hiit": (20, 35, 0.70, 0.90, 15, 0, 12),
}
_HW = [0, 0, 0, 0, 0, 0, .5, 2, 5, 3, 2, 2.5, 4, 3, 2, 2, 2.5, 3.5, 5, 4, 2.5, 1, .3, 0]
HOUR_W = [w / sum(_HW) for w in _HW]  # share of daily steps per local hour


def iso(t):
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_sleep(rng, bed, target, disrupted):
    """Contiguous stage segments [(stage, start, end)] in ~90 min cycles until `target` minutes asleep."""
    segs, t = [], bed
    lat = int(rng.uniform(5, 25))
    segs.append(("awake", t, t + lat * MIN))
    t += lat * MIN
    asleep, k = 0, 0
    pw = 0.35 if disrupted else 0.04
    while asleep < target:
        for stage, dur in (("light", rng.uniform(10, 25)), ("deep", rng.gauss(30 - 9 * k, 6)),
                           ("light", rng.uniform(8, 20)), ("rem", rng.uniform(8, 10 + 4 * k))):
            dur = int(dur)
            if dur < 2:
                continue
            dur = min(dur, int(target - asleep) + 1)
            segs.append((stage, t, t + dur * MIN))
            t += dur * MIN
            asleep += dur
            if asleep >= target:
                break
            if rng.random() < pw:
                w = int(rng.uniform(3, 15) if disrupted else rng.uniform(2, 8))
                segs.append(("awake", t, t + w * MIN))
                t += w * MIN
        k += 1
    return segs


def gen_user(uid, a, out):
    rng = random.Random(f"{a.seed}:{uid}")
    name = rng.choices(list(PERSONAS), [p[0] for p in PERSONAS.values()])[0]
    _, rhr_m, rhr_sd, steps_m, wpw, alo, ahi = PERSONAS[name]
    age = rng.randint(alo, ahi)
    hrmax = round(208 - 0.7 * age)
    rhr0 = rng.gauss(rhr_m, rhr_sd)
    tz = ZoneInfo(rng.choice(TZS))
    chrono = min(25.5, max(21.5, rng.gauss(23.2, 0.75)))  # bedtime, hours after midnight of the day before
    need = rng.gauss(7.0, 0.8)
    p_dis = 0.30 if rng.random() < 0.15 else 0.08
    tau = {"athlete": 2.0, "older": 4.5}.get(name, 3.5)
    lo_hr = 30 if name == "athlete" else 35
    device = "d" + uid[1:]
    d0, n = date.fromisoformat(a.start), a.days
    day = lambda k: d0 + timedelta(days=k)
    utc = lambda d, h: (datetime.combine(d, time(0), tzinfo=tz) + timedelta(hours=h)).astimezone(UTC)

    # --- device-off: whole days (some multi-day)
    offdays = set()
    for k in range(n):
        if rng.random() < 0.015:
            for j in range(1 if rng.random() > 0.25 else rng.randint(2, 3)):
                offdays.add(day(k + j))
    off = [(utc(d, 0), utc(d + timedelta(days=1), 0)) for d in sorted(offdays) if d0 <= d < day(n)]

    # --- sleep (night k ends on the morning of day(k); beds[n] only used to fit evening workouts)
    beds, wake, nights, dis_night, busy, tl = {}, {}, {}, {}, [], []
    for k in range(n + 1):
        wd = day(k).weekday()
        beds[k] = utc(day(k - 1), chrono + (0.75 if wd in (5, 6) else 0))
        disrupted = rng.random() < p_dis
        target = rng.gauss((need + (0.6 if wd >= 5 else 0)) * 60, 20)
        if disrupted and rng.random() < 0.5:
            target *= 0.82
        target = min(600, max(240, target))
        dis_night[k] = disrupted
        if k == n or day(k) in offdays or day(k - 1) in offdays:
            continue
        segs = make_sleep(rng, beds[k], target, disrupted)
        nights[k], wake[k] = segs, segs[-1][2]
        busy.append((beds[k], wake[k]))
        for stage, s, e in segs:
            tl.append((s, e, "s", (stage, disrupted)))

    # --- workouts
    workouts = []
    for k in range(n):
        if day(k) in offdays:
            continue
        weekend = day(k).weekday() >= 5
        if rng.random() >= min(0.9, wpw / 7 * (1.3 if weekend else 0.9)):
            continue
        typ = rng.choice(list(WORKOUTS))
        lo, hi, il, ih, spm, kmh, kpm = WORKOUTS[typ]
        dur = rng.randint(lo, hi)
        morning = rng.random() < 0.5
        s = utc(day(k), rng.uniform(6.5, 8.0) if morning else rng.uniform(17.5, 19.5))
        if k in wake and s < wake[k] + 30 * MIN:
            s = utc(day(k), rng.uniform(17.5, 19.5))
        e = s + dur * MIN
        if e + 15 * MIN > beds[k + 1]:
            continue
        w = dict(s=s, e=e, type=typ, dur=dur, spm=spm, kmh=kmh, kpm=kpm, hiit=typ == "hiit", hrs=[],
                 int=rng.uniform(il, ih), day=day(k))
        workouts.append(w)
        busy.append((s, e + 15 * MIN))
        tl.append((s, e, "w", w))
        tl.append((e, e + 15 * MIN, "r", w))

    # --- charging windows (20-60 min), only where nothing else happens
    for k in range(n):
        if day(k) in offdays or rng.random() >= 0.5:
            continue
        for _ in range(2):
            s = utc(day(k), rng.choice([rng.uniform(7.5, 9), rng.uniform(20.5, 22)]))
            e = s + rng.randint(20, 60) * MIN
            if all(e <= bs or s >= be for bs, be in busy):
                off.append((s, e))
                break
    off.sort()
    off_starts = [o[0] for o in off]
    tl.sort(key=lambda x: x[0])
    tl_starts = [x[0] for x in tl]

    def is_off(t):
        i = bisect.bisect_right(off_starts, t) - 1
        return i >= 0 and t < off[i][1]

    def state(t):
        i = bisect.bisect_right(tl_starts, t) - 1
        return tl[i] if i >= 0 and t < tl[i][1] else None

    # --- per-day baselines
    day_rhr = {day(k): rhr0 + rng.gauss(0, 2.5) + (2 if dis_night[k] else 0) for k in range(n)}
    day_steps = {day(k): max(500, rng.gauss(steps_m, steps_m * 0.25)) * (0.85 if day(k).weekday() >= 5 else 1)
                 for k in range(n)}

    def emit(metric, ts, value, unit, attrs, quality="ok", end=None):
        eid = hashlib.sha1(f"{a.seed}|{uid}|{metric}|{iso(ts)}".encode()).hexdigest()[:16]
        ev = {"schema_version": "1", "event_id": eid, "user_id": uid, "device_id": device, "metric": metric,
              "event_ts": iso(ts), "tz_offset_min": int(ts.astimezone(tz).utcoffset().total_seconds() // 60),
              "value": value, "unit": unit, "quality": quality, "ingest_ts": None, "attrs": attrs}
        delay = min(172800, rng.lognormvariate(math.log(1800), 1.2)) if rng.random() < 0.03 else rng.uniform(5, 120)
        for rep in range(2 if rng.random() < 0.007 else 1):  # re-send = same event_id, later ingest_ts
            ing = (end or ts) + timedelta(seconds=int(delay + (rng.uniform(60, 3600) if rep else 0)))
            ev["ingest_ts"] = iso(ing)
            out.append((ev["ingest_ts"], json.dumps(ev, separators=(",", ":"))))

    vrng = random.Random(f"{a.seed}:{uid}:violations")  # own stream: the base data does not depend on the violations

    def violate(metric, start, value, attrs):
        """Sometimes the device gets a consistency rule wrong (always schema-valid): a duration that is not end minus
        start, an end before the start, and for workouts the peak and average heart rate swapped."""
        r, m = vrng.random(), a.violations
        wrong = value + vrng.choice([-1, 1]) * vrng.randint(60, 600)
        if metric == "sleep_stage":
            bad = 0.010 * m, 0.003 * m  # wrong duration, end before start
        else:
            bad = 0.050 * m, 0.030 * m
        if r < bad[0]:
            return max(1, wrong), attrs
        if r < bad[0] + bad[1]:
            return value, {**attrs, "end_ts": iso(start - timedelta(seconds=vrng.randint(60, 600)))}
        if metric == "workout" and r < bad[0] + bad[1] + 0.050 * m:
            return value, {**attrs, "avg_hr": attrs["max_hr"], "max_hr": attrs["avg_hr"]}
        return value, attrs

    for k, segs in nights.items():
        sid = f"{uid}-{day(k).isoformat()}"
        for stage, s, e in segs:
            value, attrs = violate("sleep_stage", s, int((e - s).total_seconds()), {"stage": stage, "end_ts": iso(e), "session_id": sid})
            emit("sleep_stage", s, value, "s", attrs, end=e)

    ws, we = utc(d0, 0), utc(day(n), 0)

    # --- heart rate
    t = ws
    while t < we:
        rr = day_rhr[t.astimezone(tz).date()]
        st = state(t)
        if st is None:
            v, step = rr + rng.expovariate(1 / 9), rng.randint(360, 840)  # p5 of awake HR ~ resting HR
        elif st[2] == "s":
            stage, dis = st[3]
            v = rr + rng.gauss(4, 3) if stage == "awake" else \
                rr * 0.88 + rng.gauss(0, 2) + (7 if dis else 0) + (3 if stage == "rem" else 0)
            step = rng.randint(420, 780)
        else:
            w = st[3]
            base = day_rhr[w["day"]] + 8
            whr = lambda m: base + (base + w["int"] * (hrmax - base) - base) * min(1, m / 2) + min(12, 0.08 * m) + \
                (0.08 * (hrmax - base) * math.sin(math.pi * m / 2) if w["hiit"] else 0)
            if st[2] == "w":
                v, step = whr((t - w["s"]).total_seconds() / 60) + rng.gauss(0, 3), 30
            else:
                r = (t - w["e"]).total_seconds() / 60
                v = base + 10 + (whr(w["dur"]) - base - 10) * math.exp(-r / tau) + rng.gauss(0, 2)
                step = 60
        v = int(round(min(max(v, lo_hr), hrmax)))
        if st and st[2] == "w":
            st[3]["hrs"].append(v)
        if not is_off(t):
            r = rng.random()
            if r >= 0.01:  # 1% dropout
                q = "ok"
                if r < 0.013:  # 0.3% artefact; the device flags only half (the rest must be caught by data-quality rules)
                    v, q = rng.choice([0, 255, v + 60]), rng.choice(["suspect", "ok"])
                emit("heart_rate", t, v, "bpm", {}, q)
        t += timedelta(seconds=step)

    # --- steps: 5-min buckets, only when > 0 and awake
    extra = {}
    for w in workouts:
        b = w["s"] - timedelta(seconds=w["s"].timestamp() % 300)
        while b < w["e"]:
            ov = (min(b + 5 * MIN, w["e"]) - max(b, w["s"])).total_seconds() / 60
            extra[b] = extra.get(b, 0) + w["spm"] * ov
            b += 5 * MIN
    t = ws
    while t < we:
        st = state(t)
        if not (st and st[2] == "s") and not is_off(t):
            loc = t.astimezone(tz)
            base = day_steps[loc.date()] * HOUR_W[loc.hour] / 12 / 0.7
            steps = (base * rng.lognormvariate(-0.18, 0.6) if rng.random() >= 0.3 else 0) + extra.get(t, 0)
            if steps >= 1:
                emit("steps", t, min(1000, int(steps)), "count", {"interval_s": 300})
        t += 5 * MIN

    # --- workout summaries
    for w in workouts:
        if not w["hrs"]:
            continue
        h = w["hrs"]
        value, attrs = violate("workout", w["s"], w["dur"] * 60,
                               {"type": w["type"], "end_ts": iso(w["e"]), "avg_hr": round(sum(h) / len(h)), "max_hr": max(h),
                                "kcal": round(w["dur"] * w["kpm"] * rng.uniform(0.9, 1.1)),
                                "distance_m": round(w["dur"] / 60 * w["kmh"] * 1000 * rng.gauss(1, 0.05))})
        emit("workout", w["s"], value, "s", attrs, end=w["e"])


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--users", type=int, default=100)
    ap.add_argument("--first-user", type=int, default=1,
                    help="number of the first user (u0001 = 1): new numbers are new people, the others do not change")
    ap.add_argument("--start", default="2026-10-01", help="first local day (YYYY-MM-DD)")
    ap.add_argument("--days", type=int, default=31)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--violations", type=float, default=1.0,
                    help="multiplier for how often sleep and workout events break the contract's consistency rules (0 = never)")
    ap.add_argument("--out", default="data/events.ndjson", help="file path, or - for stdout")
    a = ap.parse_args()
    out = []
    for i in range(a.first_user - 1, a.first_user - 1 + a.users):
        gen_user(f"u{i + 1:04d}", a, out)
    out.sort()
    if a.out == "-":
        f = sys.stdout
    else:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        f = open(a.out, "w")
    for _, line in out:
        f.write(line + "\n")
    counts = {}
    for _, line in out:
        m = json.loads(line)["metric"]
        counts[m] = counts.get(m, 0) + 1
    print(f"{len(out)} events {counts}", file=sys.stderr)


if __name__ == "__main__":
    main()
