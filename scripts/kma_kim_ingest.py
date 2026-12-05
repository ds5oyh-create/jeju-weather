#!/usr/bin/env python3
"""Collect KMA KIM near-surface temperature forecasts through API 30.

This is an additive, read-only ingestion path. It writes a separate JSON dataset;
it does not alter the existing ensemble weights or training snapshots.
"""
import json
import math
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/url/nwp_nc_tser_down.php"
OUT_DIR = Path("jeju_weather_data/kim_forecasts")
KST = timezone(timedelta(hours=9))
STATIONS = [
    {"name": "제주", "stn": 184, "lat": 33.5141, "lon": 126.5297},
    {"name": "고산", "stn": 185, "lat": 33.2938, "lon": 126.1628},
    {"name": "성산", "stn": 188, "lat": 33.3868, "lon": 126.8802},
    {"name": "서귀포", "stn": 189, "lat": 33.2461, "lon": 126.5653},
]
MODELS = [
    {"id": "KIMR", "label": "KIM 지역", "group": "KIMR", "vars": "T2",
     "hf1": 0, "hf2": 24, "hf_int": 1, "max_distance_km": 12.0},
    {"id": "KIMG", "label": "KIM 전구", "group": "KIMG", "vars": "t2m",
     "hf1": 0, "hf2": 48, "hf_int": 3, "max_distance_km": 15.0},
    {"id": "KIML", "label": "KIM 국지", "group": "KIML", "vars": "T2",
     "hf1": 0, "hf2": 48, "hf_int": 1, "max_distance_km": 5.0},
]

def distance_km(lat1, lon1, lat2, lon2):
    radius = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2-lat1), math.radians(lon2-lon1)
    a = math.sin(dp/2)**2 + math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
    return radius * 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))

def parse_rows(body, tmfc):
    rows = []
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) < 6:
            continue
        try:
            cycle, lead, valid_time = fields[0], int(fields[1]), fields[2]
            lon, lat, temp_k = map(float, fields[3:6])
        except (ValueError, OverflowError):
            continue
        if (cycle != tmfc or not re.fullmatch(r"\d{10}", valid_time)
            or lead < 0 or not (-180 <= lon <= 180) or not (-90 <= lat <= 90)
            or lon == -999 or lat == -999 or not math.isfinite(temp_k)
            or abs(temp_k) >= 1.0e19):
            continue
        rows.append({
            "lead_hour": lead, "valid_time_utc": valid_time,
            "grid_lon": lon, "grid_lat": lat,
            "temperature_k": temp_k,
            "temperature_c": round(temp_k - 273.15, 2),
        })
    return rows

MAX_CYCLE_ATTEMPTS = 2
REQUEST_TIMEOUT = (5, 15)
REQUEST_PAUSE_SECONDS = 0.15


def candidate_cycles():
    """Check only the latest and one previous 6-hour cycle; avoid long stale-cycle scans."""
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    latest = now.replace(hour=(now.hour // 6) * 6)
    return [
        (latest - timedelta(hours=6*i)).strftime("%Y%m%d%H")
        for i in range(MAX_CYCLE_ATTEMPTS)
    ]

def main():
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        print("KIM INGEST SKIPPED: KMA_AUTH_KEY secret is missing.")
        return 0

    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-KIM30-Ingest/1.0"})
    chosen_cycle = None
    collected = {}
    attempts = []
    for tmfc in candidate_cycles():
        cycle_data = {}
        success_pairs = 0
        print(f"Checking KIM issue cycle UTC {tmfc}")
        for model in MODELS:
            cycle_data[model["id"]] = {}
            for station in STATIONS:
                params = {
                    "group": model["group"], "data": "U", "vars": model["vars"],
                    "hf1": str(model["hf1"]), "hf2": str(model["hf2"]),
                    "hf_int": str(model["hf_int"]), "tmfc": tmfc,
                    "lon": f'{station["lon"]:.5f}', "lat": f'{station["lat"]:.5f}',
                    "authKey": key,
                }
                try:
                    response = session.get(ENDPOINT, params=params, timeout=REQUEST_TIMEOUT)
                    if response.status_code != 200:
                        print(f'  {model["id"]}/{station["name"]}: HTTP {response.status_code}')
                        continue
                    rows = parse_rows(response.text or "", tmfc)
                    if not rows:
                        print(f'  {model["id"]}/{station["name"]}: no valid rows')
                        continue
                    # The service returns the model grid cell; verify it is geographically close.
                    for row in rows:
                        row["grid_distance_km"] = round(
                            distance_km(station["lat"], station["lon"], row["grid_lat"], row["grid_lon"]), 2
                        )
                    nearest = min(row["grid_distance_km"] for row in rows)
                    if nearest > model["max_distance_km"]:
                        print(f'  {model["id"]}/{station["name"]}: grid too far ({nearest:.1f} km)')
                        continue
                    cycle_data[model["id"]][str(station["stn"])] = {
                        "station": station,
                        "grid_distance_km": nearest,
                        "rows": rows,
                    }
                    success_pairs += 1
                    print(f'  {model["id"]}/{station["name"]}: PASS ({len(rows)} rows, grid {nearest:.1f} km)')
                except requests.RequestException as exc:
                    print(f'  {model["id"]}/{station["name"]}: {type(exc).__name__}')
                time.sleep(REQUEST_PAUSE_SECONDS)
        attempts.append({"tmfc": tmfc, "successful_model_station_pairs": success_pairs})
        if success_pairs:
            chosen_cycle, collected = tmfc, cycle_data
            break

    total = sum(len(v) for v in collected.values())
    if total == 0:
        print(
            "KIM INGEST WARNING: no valid model/station data in the "
            f"{len(attempts)} allowed cycle(s); preserving the previous latest archive."
        )
        return 0

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    now_kst = datetime.now(KST).isoformat(timespec="seconds")
    payload = {
        "schema_version": 1,
        "provider": "KMA APIHub API 30 nwp_nc_tser_down.php",
        "collected_at_kst": now_kst,
        "issue_time_utc": chosen_cycle,
        "units": {"temperature_k": "K", "temperature_c": "degC"},
        "models": collected,
        "coverage": attempts,
        "quality_note": "Separate observationally unverified forecast dataset; not yet included in ensemble weights.",
    }
    latest_path = OUT_DIR / "kim_temperature_latest.json"
    tmp_path = latest_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(latest_path)
    dated_path = OUT_DIR / f"kim_temperature_{now_kst[:10].replace('-', '')}.json"
    dated_tmp = dated_path.with_suffix(".json.tmp")
    dated_tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    dated_tmp.replace(dated_path)

    print(f"KIM INGEST SUMMARY: issue={chosen_cycle or 'none'}, model-station pairs={total}")
    print(f"Saved: {latest_path}")
    # No valid response should be visible in the Actions log, but must not break the established daily job.
    return 0

if __name__ == "__main__":
    sys.exit(main())
