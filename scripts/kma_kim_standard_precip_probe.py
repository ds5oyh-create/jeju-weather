#!/usr/bin/env python3
"""Bounded read-only comparison of KIM hourly-rain representations.

For each observed wet hour, request the forecast value at that hour and the
previous lead. Compare the direct value and adjacent-lead difference with
ASOS RN. No cumulative totals are published or sent to production.
"""
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/nph-kim_nc_pt_txt2_std"
ASOS_ENDPOINT = "https://apihub.kma.go.kr/api/typ01/url/kma_sfctm3.php"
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


def parse_model_value(lines):
    for line in lines:
        if not re.match(r"^\d{10}\s", line):
            continue
        fields = line.split()
        if len(fields) < 6:
            continue
        try:
            value = float(fields[4])
        except (ValueError, IndexError):
            continue
        if value == value and abs(value) < 1.0e19:
            return value
    return None


def main():
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        print("ERROR: KMA_AUTH_KEY secret missing")
        return 2

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = now - timedelta(days=10)
    kst = timezone(timedelta(hours=9))
    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-KIM-Hourly-Rain-Probe/1.0"})
    report = {
        "purpose": "Compare direct KIM forecast values and one-hour adjacent-lead differences against observed hourly rain.",
        "endpoint": ENDPOINT,
        "created_utc": now.isoformat(),
        "models": MODELS,
        "events": [],
        "responses": [],
        "hourly_comparisons": [],
        "interpretation": "Read-only wet-hour sample. No cumulative totals are emitted or used in production. Dry-hour false alarms are not evaluated.",
    }

    events = []
    for station in STATIONS:
        params = {
            "tm1": start.astimezone(kst).strftime("%Y%m%d%H%M"),
            "tm2": now.astimezone(kst).strftime("%Y%m%d%H%M"),
            "stn": str(station["stn"]),
            "help": "1",
            "disp": "0",
            "authKey": key,
        }
        try:
            response = session.get(ASOS_ENDPOINT, params=params, timeout=(10, 55))
            response.raise_for_status()
        except requests.RequestException as exc:
            print(f"ASOS_SCAN_FAIL {station['name']} {type(exc).__name__}: {str(exc)[:150]}")
            continue

        for line in (response.text or "").splitlines():
            fields = line.split()
            if len(fields) <= 44 or len(fields[0]) != 12 or not fields[0].isdigit() or fields[1] != str(station["stn"]):
                continue
            try:
                stamp = datetime.strptime(fields[0], "%Y%m%d%H%M").replace(tzinfo=kst)
                rn, ir = float(fields[15]), int(float(fields[44]))
            except (ValueError, IndexError, OverflowError):
                continue
            # KMA documents IR=1 (automatic rain observation), IR=4 (manual rain observation).
            if ir not in (1, 4) or not (0.1 <= rn < 1.0e19):
                continue

            valid_utc = stamp.astimezone(timezone.utc)
            # Select the most recent 6-hour model cycle with an available lead.
            target = valid_utc - timedelta(hours=24)
            cycle = target.replace(hour=(target.hour // 6) * 6, minute=0, second=0, microsecond=0)
            lead = int((valid_utc - cycle).total_seconds() // 3600)
            if not (1 <= lead <= 48):
                continue
            events.append({
                "station": station["name"],
                "station_id": station["stn"],
                "cycle_utc": cycle.strftime("%Y%m%d%H"),
                "valid_utc": valid_utc.strftime("%Y%m%d%H"),
                "lead_hour": lead,
                "rn_mm": round(rn, 3),
                "observation_interval_hours": 1,
                "ir": ir,
            })
        time.sleep(0.15)

    by_cycle = {}
    for event in events:
        by_cycle.setdefault(event["cycle_utc"], []).append(event)
    ranked = sorted(
        by_cycle.items(),
        key=lambda item: (
            len({e["station_id"] for e in item[1]}),
            sum(e["rn_mm"] for e in item[1]),
            item[0],
        ),
        reverse=True,
    )
    selected_cycles = [cycle for cycle, _ in ranked[:2]]
    selected_events = []
    for cycle in selected_cycles:
        strongest_by_station = {}
        for event in by_cycle[cycle]:
            old = strongest_by_station.get(event["station_id"])
            if old is None or event["rn_mm"] > old["rn_mm"]:
                strongest_by_station[event["station_id"]] = event
        selected_events.extend(strongest_by_station.values())

    report["events"] = selected_events
    print(f"ASOS_POSITIVE_RAIN_EVENTS={len(events)} SELECTED_CYCLES={selected_cycles}")
    for event in selected_events:
        print("SELECTED_ASOS_EVENT " + json.dumps(event, ensure_ascii=False))

    if not selected_events:
        Path("kim_standard_precip_probe.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print("RESULT: NO_RECENT_POSITIVE_RAIN_EVENT; no KIM requests made.")
        return 0

    request_count = 0
    for event in selected_events:
        station = next(s for s in STATIONS if s["stn"] == event["station_id"])
        target_lead = event["lead_hour"]
        requested_leads = (target_lead - 1, target_lead)
        for model in MODELS:
            for lead in requested_leads:
                params = {
                    "group": model["group"],
                    "nwp": model["nwp"],
                    "data": "U",
                    "name": model["name"],
                    "tmfc": event["cycle_utc"],
                    "hf": str(lead),
                    "disp": "A",
                    "help": "0",
                    "lat": f'{station["lat"]:.5f}',
                    "lon": f'{station["lon"]:.5f}',
                    "authKey": key,
                }
                safe_params = {k: v for k, v in params.items() if k != "authKey"}
                started = time.monotonic()
                result = {
                    "model": model["group"],
                    "variable": model["name"],
                    "unit": model["unit"],
                    "event": event,
                    "requested_lead_hour": lead,
                    "params": safe_params,
                }
                try:
                    response = session.get(ENDPOINT, params=params, timeout=(8, 45))
                    body = (response.text or "").strip()
                    lines = [line.strip() for line in body.splitlines() if line.strip()]
                    result.update({
                        "http_status": response.status_code,
                        "elapsed_seconds": round(time.monotonic() - started, 2),
                        "body_bytes": len(body),
                        "line_count": len(lines),
                        "raw_lines": lines,
                        "status": "response" if response.status_code == 200 and body else "http_or_empty",
                    })
                    print(
                        f'{model["group"]}/{station["name"]} cycle={event["cycle_utc"]} '
                        f'lead={lead} HTTP={response.status_code} '
                        f'{result["elapsed_seconds"]:.1f}s'
                    )
                except requests.RequestException as exc:
                    result.update({
                        "status": "request_failed",
                        "error": f"{type(exc).__name__}: {str(exc)[:180]}",
                        "elapsed_seconds": round(time.monotonic() - started, 2),
                    })
                    print(f'{model["group"]}/{station["name"]} lead={lead} FAIL {result["error"]}')
                report["responses"].append(result)
                request_count += 1
                time.sleep(0.25)

    comparisons = []
    for event in selected_events:
        for model in MODELS:
            rows = [
                row for row in report["responses"]
                if row["model"] == model["group"]
                and row["event"]["station_id"] == event["station_id"]
                and row["event"]["cycle_utc"] == event["cycle_utc"]
            ]
            by_lead = {
                row["requested_lead_hour"]: parse_model_value(row.get("raw_lines", []))
                for row in rows if row.get("status") == "response"
            }
            target_value = by_lead.get(event["lead_hour"])
            previous_value = by_lead.get(event["lead_hour"] - 1)
            comparisons.append({
                "model": model["group"],
                "station": event["station"],
                "cycle_utc": event["cycle_utc"],
                "valid_utc": event["valid_utc"],
                "observed_hourly_rn_mm": event["rn_mm"],
                "target_raw_value_mm": target_value,
                "previous_raw_value_mm": previous_value,
                "one_hour_difference_mm": (
                    round(target_value - previous_value, 4)
                    if target_value is not None and previous_value is not None else None
                ),
            })

    report["hourly_comparisons"] = comparisons
    for model in MODELS:
        rows = [row for row in comparisons if row["model"] == model["group"]]
        direct_errors = [
            abs(row["target_raw_value_mm"] - row["observed_hourly_rn_mm"])
            for row in rows if row["target_raw_value_mm"] is not None
        ]
        delta_errors = [
            abs(row["one_hour_difference_mm"] - row["observed_hourly_rn_mm"])
            for row in rows if row["one_hour_difference_mm"] is not None
        ]
        direct_mae = sum(direct_errors) / len(direct_errors) if direct_errors else None
        delta_mae = sum(delta_errors) / len(delta_errors) if delta_errors else None
        print(
            f'{model["group"]} direct-value MAE={direct_mae:.3f}mm n={len(direct_errors)}'
            if direct_mae is not None else f'{model["group"]} direct-value MAE unavailable'
        )
        print(
            f'{model["group"]} one-hour-difference MAE={delta_mae:.3f}mm n={len(delta_errors)}'
            if delta_mae is not None else f'{model["group"]} one-hour-difference MAE unavailable'
        )

    Path("kim_standard_precip_probe.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    successful = sum(1 for row in report["responses"] if row.get("status") == "response")
    print(f"SUMMARY responses={successful}/{request_count} wet_events={len(selected_events)}")
    print("NOTE: wet-event-only comparison; dry-case false alarms are not measured.")
    print("RESULT: " + ("PASS" if successful else "CHECK"))
    return 0 if successful else 1


if __name__ == "__main__":
    raise SystemExit(main())
