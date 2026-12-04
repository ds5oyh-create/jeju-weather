#!/usr/bin/env python3
"""Read-only KIMR RAIN latency survey for all configured Jeju ASOS/AWS stations."""
import concurrent.futures
import csv
import json
import math
import os
import re
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/url/nwp_nc_tser_down.php"
THREAD_LOCAL = threading.local()


def session():
    if not hasattr(THREAD_LOCAL, "session"):
        THREAD_LOCAL.session = requests.Session()
        THREAD_LOCAL.session.headers["User-Agent"] = "JejuWeather-KIMR-Jeju-Station-Latency-Survey/1.0"
    return THREAD_LOCAL.session


def haversine(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2-lat1), math.radians(lon2-lon1)
    a = math.sin(dp/2)**2 + math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
    return 2*r*math.atan2(math.sqrt(a), math.sqrt(1-a))


def parse_rows(body):
    rows = []
    for line in body.splitlines():
        f = line.split()
        if len(f) < 6:
            continue
        try:
            cycle, lead, valid = f[0], int(f[1]), f[2]
            lon, lat, value = map(float, f[3:6])
        except (ValueError, OverflowError):
            continue
        if (re.fullmatch(r"\d{10}", cycle) and re.fullmatch(r"\d{10}", valid)
                and lead >= 0 and math.isfinite(lon) and math.isfinite(lat)
                and math.isfinite(value) and abs(value) < 1e19):
            rows.append({"cycle": cycle, "lead": lead, "valid_time": valid,
                         "lon": lon, "lat": lat, "value": value, "raw": line.strip()})
    return rows


def probe(station, tmfc, key):
    params = {"group": "KIMR", "data": "U", "vars": "RAIN",
              "hf1": "0", "hf2": "24", "hf_int": "1",
              "tmfc": tmfc, "lon": f'{station["lon"]:.5f}',
              "lat": f'{station["lat"]:.5f}', "authKey": key}
    started = time.monotonic()
    attempts = []
    for attempt in range(1, 4):
        attempt_start = time.monotonic()
        try:
            response = session().get(ENDPOINT, params=params, timeout=(8, 35))
            elapsed = time.monotonic() - attempt_start
            rows = [r for r in parse_rows(response.text or "") if r["cycle"] == tmfc]
            if not rows:
                status = "NO_VALID_ROWS"
                detail = (response.text or "")[:300].replace(key, "[REDACTED]")
            else:
                first = rows[0]
                distance = haversine(station["lat"], station["lon"], first["lat"], first["lon"])
                status = "PASS" if response.status_code == 200 and distance <= 12 else "GRID_CHECK"
                detail = ""
            attempts.append({"attempt": attempt, "http_status": response.status_code,
                             "elapsed_seconds": round(elapsed, 2), "status": status})
            if status in ("PASS", "GRID_CHECK", "NO_VALID_ROWS"):
                return {**station, "status": status, "attempts": attempts,
                        "elapsed_seconds": round(time.monotonic()-started, 2),
                        "grid_distance_km": round(distance, 2) if rows else None,
                        "valid_rows": len(rows), "first_value_mm": first["value"] if rows else None,
                        "grid_lat": first["lat"] if rows else None,
                        "grid_lon": first["lon"] if rows else None, "detail": detail}
        except requests.RequestException as exc:
            elapsed = time.monotonic() - attempt_start
            attempts.append({"attempt": attempt, "error": type(exc).__name__,
                             "elapsed_seconds": round(elapsed, 2)})
            if attempt == 3:
                return {**station, "status": "TIMEOUT" if isinstance(exc, requests.Timeout) else "REQUEST_ERROR",
                        "attempts": attempts, "elapsed_seconds": round(time.monotonic()-started, 2),
                        "grid_distance_km": None, "valid_rows": 0, "first_value_mm": None,
                        "grid_lat": None, "grid_lon": None, "detail": str(exc)[:300]}
        time.sleep(2)
    return {**station, "status": "UNKNOWN", "attempts": attempts,
            "elapsed_seconds": round(time.monotonic()-started, 2)}


def main():
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        raise SystemExit("KMA_AUTH_KEY secret is missing")
    requested = os.environ.get("REQUESTED_TMFC", "AUTO").strip().upper()
    if requested == "AUTO":
        now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        tmfc = (now.replace(hour=(now.hour // 6) * 6) - timedelta(hours=6)).strftime("%Y%m%d%H")
    else:
        if not re.fullmatch(r"\d{10}", requested):
            raise SystemExit("REQUESTED_TMFC must be AUTO or UTC YYYYMMDDHH")
        tmfc = requested

    cache = json.loads(Path("jeju_weather_data/jeju_aws_stations_cache.json").read_text(encoding="utf-8"))
    stations = [
        {"name": "제주", "stn": 184, "type": "ASOS", "lat": 33.5141, "lon": 126.5297},
        {"name": "고산", "stn": 185, "type": "ASOS", "lat": 33.2938, "lon": 126.1628},
        {"name": "성산", "stn": 188, "type": "ASOS", "lat": 33.3868, "lon": 126.8802},
        {"name": "서귀포", "stn": 189, "type": "ASOS", "lat": 33.2461, "lon": 126.5653},
    ]
    for name, item in cache["stations"].items():
        stations.append({"name": name, "stn": item["stn"], "type": "AWS",
                         "lat": item["lat"], "lon": item["lon"]})
    print(f"Surveying {len(stations)} Jeju stations (4 ASOS + {len(stations)-4} AWS), KIMR RAIN, UTC cycle {tmfc}")
    results = []
    # Modest concurrency allows comparable near-simultaneous sampling without flooding the API.
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(probe, st, tmfc, key): st for st in stations}
        for future in concurrent.futures.as_completed(futures):
            result = future.result()
            results.append(result)
            print(json.dumps({k: result.get(k) for k in
                              ("type", "name", "stn", "status", "elapsed_seconds",
                               "grid_distance_km", "valid_rows", "attempts")},
                             ensure_ascii=False), flush=True)
    results.sort(key=lambda x: (x["type"], x["stn"]))
    counts = {}
    for r in results:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    Path("kimr_jeju_station_latency.json").write_text(
        json.dumps({"tmfc_utc": tmfc, "station_count": len(results),
                    "counts": counts, "results": results}, ensure_ascii=False, indent=2),
        encoding="utf-8")
    with open("kimr_jeju_station_latency.csv", "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=["type", "name", "stn", "lat", "lon",
            "status", "elapsed_seconds", "grid_distance_km", "valid_rows", "first_value_mm"])
        writer.writeheader()
        writer.writerows([{k: r.get(k) for k in writer.fieldnames} for r in results])
    print("SUMMARY " + json.dumps({"tmfc_utc": tmfc, "station_count": len(results),
                                    "counts": counts}, ensure_ascii=False))
    print("No production forecast, ensemble weights, or training data were modified.")
    return 0 if counts.get("PASS", 0) == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
