#!/usr/bin/env python3
"""Read-only KIMG ensemble readiness probe at Jeju ASOS stations."""
import json
import math
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/url/nwp_nc_tser_down.php"
STATIONS = [
    {"name": "제주", "stn": 184, "lat": 33.5141, "lon": 126.5297},
    {"name": "고산", "stn": 185, "lat": 33.2938, "lon": 126.1628},
    {"name": "성산", "stn": 188, "lat": 33.3868, "lon": 126.8802},
    {"name": "서귀포", "stn": 189, "lat": 33.2461, "lon": 126.5653},
]
# KIMG ensemble activation requires only temperature and precipitation.
# Wind is intentionally excluded; snow is probed separately because it is optional.
VARIABLES = {
    "t2m": {"role": "temperature", "unit": "K"},
    "prec_acc": {"role": "precip_accumulation", "unit": "kg/m2"},
    "snowd": {"role": "snow_depth", "unit": "m"},
    "snowc_acc": {"role": "convective_snow_accumulation", "unit": "kg/m2"},
    "snowl_acc": {"role": "large_scale_snow_accumulation", "unit": "kg/m2"},
}


def distance_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def parse_rows(body, cycle):
    rows = []
    for line in body.splitlines():
        fields = line.split()
        if len(fields) < 6:
            continue
        try:
            row_cycle, lead, valid_time = fields[0], int(fields[1]), fields[2]
            lon, lat, value = map(float, fields[3:6])
        except (ValueError, OverflowError):
            continue
        if (row_cycle == cycle and re.fullmatch(r"\d{10}", valid_time)
                and lead >= 0 and math.isfinite(lon) and math.isfinite(lat)
                and math.isfinite(value) and abs(value) < 1e19):
            rows.append({
                "cycle": row_cycle, "lead": lead, "valid_time": valid_time,
                "lon": lon, "lat": lat, "value": value,
            })
    return sorted(rows, key=lambda x: x["lead"])


def candidate_cycles():
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    latest = now.replace(hour=(now.hour // 6) * 6) - timedelta(hours=6)
    return [(latest - timedelta(hours=6 * i)).strftime("%Y%m%d%H") for i in range(3)]


def probe_one(station, variable, cycle, key):
    params = {
        "group": "KIMG", "data": "U", "vars": variable,
        "hf1": "0", "hf2": "48", "hf_int": "3",
        "tmfc": cycle, "lon": f'{station["lon"]:.5f}',
        "lat": f'{station["lat"]:.5f}', "authKey": key,
    }
    started = time.monotonic()
    attempts = []
    for attempt in range(1, 3):
        try:
            response = requests.get(ENDPOINT, params=params, timeout=(8, 45))
            body = response.text or ""
            rows = parse_rows(body, cycle)
            errors = [x.strip() for x in body.splitlines()
                      if re.search(r"#\s*ERROR\s*:", x, re.I)]
            attempts.append({
                "attempt": attempt, "http_status": response.status_code,
                "elapsed_s": round(time.monotonic() - started, 2),
                "rows": len(rows), "api_errors": errors[:3],
            })
            if response.status_code == 200 and rows:
                first = rows[0]
                dist = distance_km(station["lat"], station["lon"], first["lat"], first["lon"])
                return {
                    **station, "variable": variable, "cycle": cycle,
                    "status": "PASS" if dist <= 15 else "GRID_DISTANCE_CHECK",
                    "rows": rows, "grid_distance_km": round(dist, 2),
                    "attempts": attempts,
                }
            if re.search(r"variable\s+not\s+found|unknown\s+variable|invalid\s+variable", body, re.I):
                break
        except requests.RequestException as exc:
            attempts.append({
                "attempt": attempt, "error": f"{type(exc).__name__}: {str(exc)[:160]}",
                "elapsed_s": round(time.monotonic() - started, 2),
            })
    return {
        **station, "variable": variable, "cycle": cycle,
        "status": "NO_VALID_ROWS", "rows": [], "attempts": attempts,
    }


def main():
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        raise SystemExit("KMA_AUTH_KEY secret is missing")
    cycles = candidate_cycles()
    print(f"KIMG CORE-ONLY probe cycles (UTC): {cycles}", flush=True)
    report = {
        "schema_version": 1,
        "created_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "cycles": cycles, "results": [],
    }
    jobs = [(st, var, cycles[0]) for st in STATIONS for var in VARIABLES]
    # Sequential requests reduce pressure on the KMA API and make failures attributable.
    for i, (st, var, cycle) in enumerate(jobs, 1):
        try:
            item = probe_one(st, var, cycle, key)
        except Exception as exc:
            item = {"station": st["name"], "variable": var,
                    "cycle": cycle, "status": "EXCEPTION",
                    "error": f"{type(exc).__name__}: {str(exc)[:200]}"}
        report["results"].append(item)
        rows = item.get("rows", [])
        vals = [x["value"] for x in rows]
        print(json.dumps({
            "station": st["name"], "variable": var, "cycle": cycle,
            "status": item["status"], "row_count": len(rows),
            "first": rows[0] if rows else None,
            "last": rows[-1] if rows else None,
            "min": min(vals) if vals else None,
            "max": max(vals) if vals else None,
            "grid_distance_km": item.get("grid_distance_km"),
            "attempts": item.get("attempts", []),
        }, ensure_ascii=False), flush=True)
        print(f"PROGRESS {i}/{len(jobs)}", flush=True)
    report["summary"] = {
        "passed": sum(1 for x in report["results"] if x["status"] == "PASS"),
        "failed": sum(1 for x in report["results"] if x["status"] != "PASS"),
        "total": len(report["results"]),
    }

    # 같은 실응답을 앱의 실제 KIMG 변환기로 통과시켜 UTC→KST 정렬과 적설 결측 처리를 검증한다.
    import app as app_module
    integration_ok = 0
    for station in STATIONS:
        rows_by_var = {
            item["variable"]: item.get("rows", [])
            for item in report["results"] if item.get("name") == station["name"]
        }
        hourly = app_module._kimg_build_hourly(station, rows_by_var)
        if hourly is None:
            print(f"APP_TRANSFORM {station['name']} NO_CORE_DATA", flush=True)
            continue
        first_utc = datetime.strptime(rows_by_var["t2m"][0]["valid_time"], "%Y%m%d%H")
        kst_aligned = hourly.index[0] == first_utc + timedelta(hours=9)
        rain_ok = hourly["precipitation_kimg"].notna().sum() >= 12
        snow_present = "snowc_acc" in rows_by_var and "snowl_acc" in rows_by_var
        snow_missing_is_nan = snow_present or hourly["snowfall_probability_kimg"].isna().all()
        ok = kst_aligned and rain_ok and snow_missing_is_nan
        integration_ok += int(ok)
        print(json.dumps({
            "APP_TRANSFORM": station["name"], "hours": len(hourly),
            "KST_alignment": kst_aligned, "rain_valid_hours": int(hourly["precipitation_kimg"].notna().sum()),
            "snow_fields_present": snow_present,
            "snow_probability_valid_hours": int(hourly["snowfall_probability_kimg"].notna().sum()),
            "status": "PASS" if ok else "FAIL"
        }, ensure_ascii=False), flush=True)
    report["app_transform_passed"] = integration_ok
    with open("kimg_ensemble_probe.json", "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print("SUMMARY " + json.dumps(report["summary"], ensure_ascii=False) +
          f" | APP_TRANSFORM {integration_ok}/{len(STATIONS)}", flush=True)
    if report["summary"]["passed"] == 0 or integration_ok == 0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
