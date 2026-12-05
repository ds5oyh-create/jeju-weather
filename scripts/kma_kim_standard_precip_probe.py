#!/usr/bin/env python3
"""Short read-only probe of standardized KIM NC precipitation point responses.

This first-stage probe preserves complete raw responses so the standardized
record layout can be verified before any rainfall conversion is implemented.
No ensemble/cache/weight data is changed.
"""
import json, os, re, sys, time
from datetime import datetime, timedelta, timezone
from pathlib import Path
import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/nph-kim_nc_pt_txt2_std"
MODELS = [
    {"group": "KIMG", "nwp": "NE57", "name": "prec_acc", "unit": "kg/m2"},
    {"group": "KIMR", "nwp": "R030", "name": "RAIN", "unit": "mm"},
    {"group": "KIML", "nwp": "L010", "name": "RAIN", "unit": "mm"},
]
STATIONS = [
    {"name": "제주", "stn": 184, "lat": 33.5141, "lon": 126.5297},
    {"name": "고산", "stn": 185, "lat": 33.2938, "lon": 126.1628},
    {"name": "성산", "stn": 188, "lat": 33.3868, "lon": 126.8802},
    {"name": "서귀포", "stn": 189, "lat": 33.2461, "lon": 126.5653},
]
ASOS_ENDPOINT = "https://apihub.kma.go.kr/api/typ01/url/kma_sfctm3.php"

def main():
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        print("ERROR: KMA_AUTH_KEY secret missing")
        return 2
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = now - timedelta(days=10)
    kst = timezone(timedelta(hours=9))
    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-KIM-Standard-Precip-Probe/1.0"})
    report = {
        "purpose": "One-hour observed-rain event probe; compare direct values with adjacent-lead differences",
        "endpoint": ENDPOINT,
        "created_utc": now.isoformat(),
        "models": MODELS,
        "events": [],
        "responses": [],
        "interpretation": "Read-only comparison of direct forecast values versus one-hour adjacent-lead differences; no cumulative totals are published or used in production.",
    }
    events = []
    # 10 days, one request per station; KMA ASOS returns the full requested range.
    for st in STATIONS:
        params = {
            "tm1": start.astimezone(kst).strftime("%Y%m%d%H%M"),
            "tm2": now.astimezone(kst).strftime("%Y%m%d%H%M"),
            "stn": str(st["stn"]), "help": "1", "disp": "0", "authKey": key,
        }
        try:
            r = session.get(ASOS_ENDPOINT, params=params, timeout=(10, 45))
            r.raise_for_status()
        except requests.RequestException as exc:
            print(f"ASOS_SCAN_FAIL {st['name']} {type(exc).__name__}: {str(exc)[:150]}")
            continue
        for line in (r.text or "").splitlines():
            f = line.split()
            if len(f) <= 44 or len(f[0]) != 12 or not f[0].isdigit() or f[1] != str(st["stn"]):
                continue
            try:
                stamp = datetime.strptime(f[0], "%Y%m%d%H%M").replace(tzinfo=kst)
                rn, ir = float(f[15]), int(float(f[44]))
            except (ValueError, IndexError, OverflowError):
                continue
            if ir not in (1, 4) or not (0.1 <= rn < 1.0e19):
                continue
            valid_utc = stamp.astimezone(timezone.utc)
            # Only observations with an available forecast lead in the most recent 5 days.
            target = valid_utc - timedelta(hours=24)
            cycle = target.replace(hour=(target.hour // 6) * 6, minute=0, second=0, microsecond=0)
            lead = int((valid_utc - cycle).total_seconds() // 3600)
            if not (0 <= lead <= 48):
                continue
            events.append({
                "station": st["name"], "station_id": st["stn"],
                "cycle_utc": cycle.strftime("%Y%m%d%H"),
                "valid_utc": valid_utc.strftime("%Y%m%d%H"),
                "lead_hour": lead, "rn_mm": round(rn, 3),
                "asos_interval_hours": 1,
                "ir": ir,
            })
        time.sleep(0.15)

    # Select at most two distinct recent cycles, preferring multiple station events.
    by_cycle = {}
    for event in events:
        by_cycle.setdefault(event["cycle_utc"], []).append(event)
    ranked = sorted(
        by_cycle.items(),
        key=lambda item: (len({e["station_id"] for e in item[1]}), sum(e["rn_mm"] for e in item[1]), item[0]),
        reverse=True,
    )
    chosen_cycles = [cycle for cycle, _ in ranked[:2]]
    chosen_events = []
    for cycle in chosen_cycles:
        # At most one strongest event per station per cycle.
        per_station = {}
        for e in by_cycle[cycle]:
            old = per_station.get(e["station_id"])
            if old is None or e["rn_mm"] > old["rn_mm"]:
                per_station[e["station_id"]] = e
        chosen_events.extend(per_station.values())
    report["events"] = chosen_events
    print(f"ASOS_POSITIVE_RAIN_EVENTS={len(events)} SELECTED_CYCLES={chosen_cycles}")
    for e in chosen_events:
        print("SELECTED_ASOS_EVENT " + json.dumps(e, ensure_ascii=False))
    if not chosen_events:
        print("RESULT: NO_RECENT_POSITIVE_RAIN_EVENT; no KIM requests made.")
        # Compare the raw value at the observed hour with the adjacent-lead difference.
    # The lower MAE helps identify whether the field is hourly or cycle-accumulated.
    comparisons = []
    for event in chosen_events:
        for model in MODELS:
            rows = [r for r in report["responses"]
                    if r["model"] == model["group"]
                    and r["event"]["station_id"] == event["station_id"]
                    and r["event"]["cycle_utc"] == event["cycle_utc"]]
            by_lead = {}
            for row in rows:
                if row.get("status") != "response":
                    continue
                data_line = next((line for line in row.get("raw_lines", [])
                                  if re.match(r"^\\d{10}\\s", line)), None)
                if not data_line:
                    continue
                fields = data_line.split()
                try:
                    by_lead[row["requested_lead_hour"]] = float(fields[4])
                except (ValueError, IndexError):
                    continue
            target = by_lead.get(event["lead_hour"])
            previous = by_lead.get(max(0, event["lead_hour"] - 1))
            comparisons.append({
                "model": model["group"], "station": event["station"],
                "cycle_utc": event["cycle_utc"], "valid_utc": event["valid_utc"],
                "observed_hourly_rn_mm": event["rn_mm"],
                "target_raw_value_mm": target,
                "previous_raw_value_mm": previous,
                "one_hour_difference_mm": (
                    round(target - previous, 4)
                    if target is not None and previous is not None else None
                ),
            })
    report["hourly_comparisons"] = comparisons
    report["interpretation"] = (
        "Positive observed-rain cases only. Compare direct target values with "
        "one-hour adjacent-lead differences. No cumulative totals are emitted "
        "or used in production; dry-case false alarms are not evaluated."
    )
    for model in MODELS:
        rows = [x for x in comparisons if x["model"] == model["group"]]
        direct = [abs(x["target_raw_value_mm"] - x["observed_hourly_rn_mm"])
                  for x in rows if x["target_raw_value_mm"] is not None]
        delta = [abs(x["one_hour_difference_mm"] - x["observed_hourly_rn_mm"])
                 for x in rows if x["one_hour_difference_mm"] is not None]
        print(f'{model["group"]} direct-value MAE: {sum(direct)/len(direct):.3f} mm (n={len(direct)})'
              if direct else f'{model["group"]} direct-value MAE: no paired samples')
        print(f'{model["group"]} one-hour-difference MAE: {sum(delta)/len(delta):.3f} mm (n={len(delta)})'
              if delta else f'{model["group"]} one-hour-difference MAE: no paired samples')
    Path("kim_standard_precip_probe.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        return 0

    # Request each selected event's valid lead and the preceding ASOS interval boundary.
    # This keeps the run bounded: <= 2 cycles x 4 stations x 3 models x 2 lead times.
    request_count = 0
    for event in chosen_events:
        st = next(x for x in STATIONS if x["stn"] == event["station_id"])
        interval = 1
        leads = sorted({event["lead_hour"], max(0, event["lead_hour"] - interval)})
        for model in MODELS:
            for lead in leads:
                params = {
                    "group": model["group"], "nwp": model["nwp"], "data": "U",
                    "name": model["name"], "tmfc": event["cycle_utc"],
                    "hf": str(lead), "disp": "A", "help": "0",
                    "lat": f'{st["lat"]:.5f}', "lon": f'{st["lon"]:.5f}',
                    "authKey": key,
                }
                safe = {k: v for k, v in params.items() if k != "authKey"}
                started = time.monotonic()
                result = {
                    "model": model["group"], "variable": model["name"], "unit": model["unit"],
                    "event": event, "requested_lead_hour": lead, "params": safe,
                }
                try:
                    response = session.get(ENDPOINT, params=params, timeout=(8, 45))
                    body = (response.text or "").strip()
                    lines = [x.strip() for x in body.splitlines() if x.strip()]
                    numeric_lines = [x for x in lines if re.search(r"^\s*[+-]?(?:\d+\.?\d*|\.\d+)(?:\s|$)", x)]
                    result.update({
                        "http_status": response.status_code,
                        "elapsed_seconds": round(time.monotonic() - started, 2),
                        "body_bytes": len(body), "line_count": len(lines),
                        "numeric_line_count": len(numeric_lines),
                        "raw_lines": lines,
                        "status": "response" if response.status_code == 200 and body else "http_or_empty",
                    })
                    print(f'{model["group"]}/{st["name"]} cycle={event["cycle_utc"]} '
                          f'lead={lead} HTTP={response.status_code} '
                          f'{result["elapsed_seconds"]:.1f}s lines={len(lines)} numeric={len(numeric_lines)}')
                    for raw in lines:
                        print("  RAW " + raw[:300])
                except requests.RequestException as exc:
                    result.update({"status": "request_failed", "error": f"{type(exc).__name__}: {str(exc)[:180]}",
                                   "elapsed_seconds": round(time.monotonic() - started, 2)})
                    print(f'{model["group"]}/{st["name"]} lead={lead} FAIL {result["error"]}')
                report["responses"].append(result)
                request_count += 1
                time.sleep(0.25)

    Path("kim_standard_precip_probe.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    ok = sum(1 for r in report["responses"] if r["status"] == "response")
    print(f"SUMMARY responses={ok}/{request_count} events={len(chosen_events)} cycles={chosen_cycles}")
    print("SEMANTICS STATUS: NOT DETERMINED; raw point responses only, no rainfall conversion.")
    print("RESULT: " + ("PASS" if ok else "CHECK") + " — inspect exact returned numeric columns before parser or production changes.")
    return 0 if ok else 1

if __name__ == "__main__":
    sys.exit(main())
