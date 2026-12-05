#!/usr/bin/env python3
"""Read-only diagnostic for KIMR/KIML candidate variables and selected KIMG retries."""
# Re-run after operator review of the KMA APIHub credential.
import json
import math
import os
import re
import time
from datetime import datetime, timedelta, timezone

import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/url/nwp_nc_tser_down.php"
UTC = timezone.utc
STATIONS = [
    {"name": "제주", "stn": 184, "lat": 33.5141, "lon": 126.5297},
    {"name": "고산", "stn": 185, "lat": 33.2938, "lon": 126.1628},
    {"name": "성산", "stn": 188, "lat": 33.3868, "lon": 126.8802},
    {"name": "서귀포", "stn": 189, "lat": 33.2461, "lon": 126.5653},
]


def distance_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def parse_rows(body, cycle):
    rows = []
    for line in (body or "").splitlines():
        fields = line.split()
        if len(fields) < 6:
            continue
        try:
            row_cycle, lead, valid_time = fields[0], int(fields[1]), fields[2]
            lon, lat, value = map(float, fields[3:6])
        except (ValueError, OverflowError):
            continue
        if (
            row_cycle == cycle
            and re.fullmatch(r"\d{10}", valid_time)
            and lead >= 0
            and math.isfinite(lon) and -180 <= lon <= 180 and lon != -999
            and math.isfinite(lat) and -90 <= lat <= 90 and lat != -999
            and math.isfinite(value) and 0 <= value < 1e19
        ):
            rows.append({
                "cycle": row_cycle, "lead": lead, "valid_time": valid_time,
                "lon": lon, "lat": lat, "value": value,
            })
    return sorted(rows, key=lambda x: x["lead"])


def issue_cycles():
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    latest = now.replace(hour=(now.hour // 6) * 6) - timedelta(hours=6)
    return [
        latest.strftime("%Y%m%d%H"),
        (latest - timedelta(hours=6)).strftime("%Y%m%d%H"),
    ]


def probe(session, key, station, group, variable, hf2, interval, max_distance_km):
    last_error = None
    attempts = []
    for cycle in issue_cycles():
        params = {
            "group": group, "data": "U", "vars": variable,
            "hf1": "0", "hf2": str(hf2), "hf_int": str(interval),
            "tmfc": cycle, "lon": f'{station["lon"]:.5f}',
            "lat": f'{station["lat"]:.5f}', "authKey": key,
        }
        for attempt in range(1, 3):
            started = time.monotonic()
            try:
                response = session.get(ENDPOINT, params=params, timeout=(8, 35))
                elapsed = round(time.monotonic() - started, 2)
                body = response.text or ""
                if response.status_code in (401, 403):
                    safe_body = body.replace(key, "[REDACTED]").strip()[:500]
                    return {
                        "station": station["name"], "stn": station["stn"],
                        "group": group, "variable": variable, "status": "AUTH_ERROR",
                        "error": f"HTTP {response.status_code}",
                        "response_excerpt": safe_body, "attempts": attempts + [{
                            "cycle": cycle, "attempt": attempt,
                            "http_status": response.status_code, "elapsed_s": elapsed,
                        }],
                    }
                rows = parse_rows(body, cycle)
                api_errors = [
                    x.strip()[:180] for x in (response.text or "").splitlines()
                    if re.search(r"#\s*ERROR\s*:", x, re.I)
                ][:2]
                attempts.append({
                    "cycle": cycle, "attempt": attempt,
                    "http_status": response.status_code, "elapsed_s": elapsed,
                    "valid_rows": len(rows), "api_errors": api_errors,
                })
                if response.status_code == 200 and rows:
                    first = rows[0]
                    nearest = min(
                        distance_km(station["lat"], station["lon"], x["lat"], x["lon"])
                        for x in rows
                    )
                    values = [x["value"] for x in rows]
                    return {
                        "station": station["name"], "stn": station["stn"],
                        "group": group, "variable": variable, "status": "PASS" if nearest <= max_distance_km else "GRID_DISTANCE_CHECK",
                        "cycle": cycle, "row_count": len(rows),
                        "first_valid_utc": first["valid_time"],
                        "last_valid_utc": rows[-1]["valid_time"],
                        "min": min(values), "max": max(values),
                        "grid_distance_km": round(nearest, 2),
                        "attempts": attempts,
                    }
                last_error = f"HTTP {response.status_code}; valid rows={len(rows)}"
                if re.search(r"variable\s+not\s+found|unknown\s+variable|invalid\s+variable", response.text or "", re.I):
                    break
            except requests.RequestException as exc:
                elapsed = round(time.monotonic() - started, 2)
                last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
                attempts.append({
                    "cycle": cycle, "attempt": attempt,
                    "error": last_error, "elapsed_s": elapsed,
                })
            if attempt == 1:
                time.sleep(1.0)
        # A single older-cycle fallback is diagnostic only; no production cache is changed.
        time.sleep(0.4)
    return {
        "station": station["name"], "stn": station["stn"],
        "group": group, "variable": variable, "status": "NO_VALID_ROWS",
        "error": last_error or "no valid rows", "attempts": attempts,
    }


def main():
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        raise SystemExit("KMA_AUTH_KEY is missing")
    cycles = issue_cycles()
    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-Ensemble-Candidate-Diagnostic/1.0"})

    jobs = []
    for group, hf2, interval, distance_limit in (
        ("KIMR", 24, 1, 12.0),
        ("KIML", 48, 1, 5.0),
    ):
        for station in STATIONS:
            for variable in ("T2", "RAIN"):
                jobs.append((station, group, variable, hf2, interval, distance_limit))
    # Retry only the three KIMG station-variable failures seen in the latest production run,
    # plus Gosan convective snow accumulation to determine whether a component is available.
    kimg_targets = [
        ("고산", "t2m"),
        ("고산", "snowc_acc"),
        ("고산", "snowl_acc"),
        ("성산", "prec_acc"),
    ]
    station_map = {s["name"]: s for s in STATIONS}
    for station_name, variable in kimg_targets:
        jobs.append((station_map[station_name], "KIMG", variable, 48, 3, 15.0))

    print(f"Diagnostic issue cycles UTC: {cycles}", flush=True)
    print(f"KMA_AUTH_KEY present: yes (length={len(key)}; value suppressed)", flush=True)
    print(f"Read-only request count: {len(jobs)}", flush=True)
    results = []
    for index, args in enumerate(jobs, 1):
        item = probe(session, key, *args)
        results.append(item)
        print(json.dumps(item, ensure_ascii=False), flush=True)
        print(f"PROGRESS {index}/{len(jobs)}", flush=True)
        if item["status"] == "AUTH_ERROR":
            print("STOP: API authentication rejected; remaining requests skipped.", flush=True)
            break

    summary = {}
    for group in ("KIMR", "KIML"):
        for variable in ("T2", "RAIN"):
            subset = [x for x in results if x["group"] == group and x["variable"] == variable]
            summary[f"{group}.{variable}"] = {
                "passed": sum(x["status"] == "PASS" for x in subset),
                "total": len(subset),
                "stations": [x["station"] for x in subset if x["status"] == "PASS"],
            }
    paired = {}
    for group in ("KIMR", "KIML"):
        by_station = {}
        for item in results:
            if item["group"] == group:
                by_station.setdefault(item["station"], {})[item["variable"]] = item["status"]
        paired[group] = {
            "stations_with_T2_and_RAIN": [
                st for st, fields in by_station.items()
                if fields.get("T2") == "PASS" and fields.get("RAIN") == "PASS"
            ],
            "total_stations": len(by_station),
        }
    for item in results:
        if item["group"] == "KIMG":
            summary[f"KIMG.{item['station']}.{item['variable']}"] = item["status"]

    report = {
        "created_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "candidate_issue_cycles_utc": cycles,
        "summary": summary,
        "paired_candidate_coverage": paired,
        "results": results,
        "safety_note": (
            "Read-only diagnostic. RAIN/prec_acc accumulation semantics and calibration must be verified "
            "before any candidate enters the scored ensemble. No production cache, weights, or snapshots changed."
        ),
    }
    with open("ensemble_candidate_diagnostic.json", "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print("SUMMARY " + json.dumps(summary, ensure_ascii=False), flush=True)
    print("PAIRED " + json.dumps(paired, ensure_ascii=False), flush=True)
    if any(x["status"] == "AUTH_ERROR" for x in results):
        raise SystemExit("KMA API authentication failed; no model availability conclusions can be drawn.")


if __name__ == "__main__":
    main()
