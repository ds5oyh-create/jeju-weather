#!/usr/bin/env python3
"""Read-only KIM accumulated-precipitation sequence diagnostic.

This script records raw forecast lead/value sequences and adjacent differences.
It deliberately does NOT label those differences as hourly precipitation:
reset/accumulation-period semantics must be established independently.
"""
import argparse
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
STATIONS = [
    {"name": "제주", "stn": 184, "lat": 33.5141, "lon": 126.5297},
    {"name": "고산", "stn": 185, "lat": 33.2938, "lon": 126.1628},
    {"name": "성산", "stn": 188, "lat": 33.3868, "lon": 126.8802},
    {"name": "서귀포", "stn": 189, "lat": 33.2461, "lon": 126.5653},
]
MODELS = [
    {"group": "KIMR", "var": "RAIN", "unit": "mm", "hf2": 24, "hf_int": 1, "distance_limit_km": 12.0},
    {"group": "KIMG", "var": "prec_acc", "unit": "kg/m2", "hf2": 48, "hf_int": 3, "distance_limit_km": 15.0},
    {"group": "KIML", "var": "RAIN", "unit": "mm", "hf2": 48, "hf_int": 1, "distance_limit_km": 5.0},
]

def distance_km(lat1, lon1, lat2, lon2):
    radius = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return radius * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

def parse_rows(body, expected_cycle):
    rows = []
    malformed = 0
    invalid = 0
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) < 6:
            malformed += 1
            continue
        try:
            cycle, lead, valid_time = fields[0], int(fields[1]), fields[2]
            lon, lat, value = map(float, fields[3:6])
        except (ValueError, OverflowError):
            malformed += 1
            continue
        if (cycle != expected_cycle or not re.fullmatch(r"\d{10}", valid_time)
            or lead < 0 or not math.isfinite(lon) or not -180 <= lon <= 180
            or not math.isfinite(lat) or not -90 <= lat <= 90
            or not math.isfinite(value) or abs(value) >= 1.0e19):
            invalid += 1
            continue
        rows.append({
            "cycle_utc": cycle, "lead_hour": lead, "valid_time_utc": valid_time,
            "grid_lon": lon, "grid_lat": lat, "raw_value": value,
        })
    rows.sort(key=lambda row: (row["lead_hour"], row["valid_time_utc"]))
    # Keep one row per lead; report duplicates rather than silently double-counting.
    deduped = {}
    duplicates = []
    for row in rows:
        lead = row["lead_hour"]
        if lead in deduped:
            duplicates.append(lead)
        deduped[lead] = row
    return list(deduped.values()), {"malformed": malformed, "invalid_or_wrong_cycle": invalid,
                                    "duplicate_leads": sorted(set(duplicates))}


ASOS_ENDPOINT = "https://apihub.kma.go.kr/api/typ01/url/kma_sfctm3.php"

def fetch_asos_hourly_rain(session, key, station_id, cycle_utc):
    """Derive hourly rain from consecutive ASOS RN_DAY accumulations (KST)."""
    cycle = datetime.strptime(cycle_utc, "%Y%m%d%H").replace(tzinfo=timezone.utc)
    start_kst = (cycle + timedelta(hours=9)).strftime("%Y%m%d%H%M")
    requested_end = cycle + timedelta(hours=57)
    now_kst = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=9))).replace(minute=0, second=0, microsecond=0)
    end_dt = min(requested_end, now_kst.astimezone(timezone.utc))
    end_kst = end_dt.astimezone(timezone(timedelta(hours=9))).strftime("%Y%m%d%H%M")
    if end_dt < cycle:
        return {}, {"records": 0, "malformed": 0, "reason": "issue_cycle_not_yet_observed",
                    "tm1_kst": start_kst, "tm2_kst": end_kst}
    params = {"tm1": start_kst, "tm2": end_kst, "stn": str(station_id),
              "help": "1", "disp": "0", "authKey": key}
    response = session.get(ASOS_ENDPOINT, params=params, timeout=(10, 40))
    response.raise_for_status()
    response_lines = (response.text or "").splitlines()
    header_samples = [line.strip() for line in response_lines if line.strip().startswith("#") and re.search(r"RN|IR|강수", line, re.I)][:12]
    daily_totals = {}
    malformed = 0
    for line in response_lines:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.replace(",", " ").split()
        if len(fields) <= 16 or not re.fullmatch(r"\d{12}", fields[0]):
            malformed += 1
            continue
        if fields[1] != str(station_id):
            continue
        try:
            stamp = datetime.strptime(fields[0], "%Y%m%d%H%M")
            rn_day = float(fields[16])  # ASOS RN_DAY: daily accumulated precipitation (mm)
        except (ValueError, IndexError):
            malformed += 1
            continue
        if stamp.minute != 0 or not math.isfinite(rn_day) or rn_day < 0 or rn_day >= 1.0e19:
            continue
        daily_totals[stamp] = rn_day

    observations = {}
    ordered = sorted(daily_totals.items())
    skipped = 0
    for index, (stamp, total) in enumerate(ordered):
        if index == 0:
            skipped += 1
            continue
        previous_stamp, previous_total = ordered[index - 1]
        if stamp - previous_stamp != timedelta(hours=1):
            skipped += 1
            continue
        if stamp.date() == previous_stamp.date():
            hourly = total - previous_total
            if hourly < -0.05:
                skipped += 1
                continue
            hourly = max(0.0, hourly)
        else:
            # RN_DAY resets at local midnight; current value is the new day's accumulation.
            hourly = total
        observations[stamp.strftime("%Y%m%d%H")] = {"rn_mm": round(hourly, 3)}
    return observations, {
        "records": len(observations), "raw_asos_rows": len(daily_totals),
        "malformed": malformed, "skipped_unpaired_or_reset": skipped,
        "tm1_kst": start_kst, "tm2_kst": end_kst,
        "source_field": "RN_DAY; hourly increments derived from consecutive observations",
        "raw_row_samples": [line for line in response_lines if line and not line.startswith("#")][:2],
        "header_samples": header_samples,
    }

def compare_with_asos(rows, observations, cycle_utc):
    """Compare forecast raw/delta hypotheses against hourly ASOS RN, without converting production data."""
    cycle = datetime.strptime(cycle_utc, "%Y%m%d%H").replace(tzinfo=timezone.utc)
    cumulative_pairs = []
    interval_pairs = []
    missing_cumulative = 0
    missing_interval = 0
    negative_deltas = 0
    for row in rows:
        lead = row["lead_hour"]
        valid = datetime.strptime(row["valid_time_utc"], "%Y%m%d%H").replace(tzinfo=timezone.utc)
        if lead <= 0:
            continue
        expected = [cycle + timedelta(hours=h) for h in range(1, lead + 1)]
        keys = [(stamp + timedelta(hours=9)).strftime("%Y%m%d%H") for stamp in expected]
        if all(key in observations for key in keys):
            observed_cumulative = sum(observations[key]["rn_mm"] for key in keys)
            cumulative_pairs.append((row["raw_value"], observed_cumulative, lead))
        else:
            missing_cumulative += 1

    for previous, current in zip(rows, rows[1:]):
        gap = current["lead_hour"] - previous["lead_hour"]
        if gap <= 0:
            continue
        delta = current["raw_value"] - previous["raw_value"]
        if delta < -0.02:
            negative_deltas += 1
            continue
        expected = [datetime.strptime(current["valid_time_utc"], "%Y%m%d%H").replace(tzinfo=timezone.utc)
                    - timedelta(hours=h) for h in range(gap - 1, -1, -1)]
        keys = [(stamp + timedelta(hours=9)).strftime("%Y%m%d%H") for stamp in expected]
        if all(key in observations for key in keys):
            observed_interval = sum(observations[key]["rn_mm"] for key in keys)
            interval_pairs.append((delta, observed_interval, gap))
        else:
            missing_interval += 1

    def stats(pairs):
        if not pairs:
            return {"n": 0, "mae_mm": None, "bias_mm": None, "forecast_sum_mm": None,
                    "observed_sum_mm": None, "lead_gaps": {}}
        errors = [forecast - observed for forecast, observed, _ in pairs]
        return {
            "n": len(pairs),
            "mae_mm": round(sum(abs(e) for e in errors) / len(errors), 4),
            "bias_mm": round(sum(errors) / len(errors), 4),
            "forecast_sum_mm": round(sum(x[0] for x in pairs), 4),
            "observed_sum_mm": round(sum(x[1] for x in pairs), 4),
            "lead_gaps": {str(g): sum(1 for x in pairs if x[2] == g)
                          for g in sorted(set(x[2] for x in pairs))},
        }
    return {
        "interpretation": "exploratory only; no accumulation rule is certified",
        "raw_value_vs_observed_cumulative_since_issue": stats(cumulative_pairs),
        "adjacent_delta_vs_observed_interval_sum": stats(interval_pairs),
        "missing_cumulative_matches": missing_cumulative,
        "missing_interval_matches": missing_interval,
        "large_negative_forecast_deltas_excluded": negative_deltas,
    }

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tmfc", default="AUTO", help="AUTO or issue time UTC YYYYMMDDHH")
    parser.add_argument("--output", default="kim_precip_semantics_report.json")
    args = parser.parse_args()

    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        print("ERROR: KMA_AUTH_KEY secret is missing.")
        return 2
    if args.tmfc.upper() == "AUTO":
        now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        tmfc = now.replace(hour=(now.hour // 6) * 6).strftime("%Y%m%d%H")
    else:
        tmfc = args.tmfc
        if not re.fullmatch(r"\d{10}", tmfc):
            print("ERROR: --tmfc must be AUTO or UTC YYYYMMDDHH.")
            return 2

    print(f"KIM PRECIPITATION SEQUENCE DIAGNOSTIC | issue cycle UTC {tmfc}")
    print("Read-only: no production forecasts, ensemble weights, or training data are changed.")
    print("IMPORTANT: adjacent differences are diagnostics only, NOT asserted hourly rainfall.")

    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-KIM-Precip-Semantics/1.0"})
    report = {
        "schema_version": 1,
        "provider": "KMA APIHub API 30 nwp_nc_tser_down.php",
        "issue_time_utc": tmfc,
        "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "purpose": "Observe raw accumulated-precipitation sequences and adjacent differences; no hourly conversion.",
        "models": {},
    }
    failures = []
    asos_cache = {}

    for model in MODELS:
        model_key = model["group"]
        report["models"][model_key] = {
            "variable": model["var"], "source_unit": model["unit"],
            "lead_interval_hours": model["hf_int"], "stations": {},
        }
        for station in STATIONS:
            params = {
                "group": model_key, "data": "U", "vars": model["var"],
                "hf1": "0", "hf2": str(model["hf2"]), "hf_int": str(model["hf_int"]),
                "tmfc": tmfc, "lon": f'{station["lon"]:.5f}',
                "lat": f'{station["lat"]:.5f}', "authKey": key,
            }
            safe_params = {k: v for k, v in params.items() if k != "authKey"}
            print(f"\nREQUEST {model_key} {station['name']}({station['stn']}) {model['var']} {json.dumps(safe_params, ensure_ascii=False)}")
            response = None
            error = None
            for attempt in range(1, 4):
                try:
                    response = session.get(ENDPOINT, params=params, timeout=(10, 40))
                    if response.status_code == 200:
                        break
                    error = f"HTTP {response.status_code}"
                except requests.RequestException as exc:
                    error = f"{type(exc).__name__}: {str(exc)[:180]}"
                if attempt < 3:
                    print(f"  attempt {attempt}/3 failed: {error}; retrying")
                    time.sleep(2)
            if response is None or response.status_code != 200:
                failures.append(f"{model_key}/{station['stn']}: {error or 'request failed'}")
                report["models"][model_key]["stations"][str(station["stn"])] = {
                    "station": station, "status": "request_failed", "error": error,
                }
                print(f"  FAIL: {error}")
                continue

            rows, parse_stats = parse_rows(response.text or "", tmfc)
            if not rows:
                failures.append(f"{model_key}/{station['stn']}: no valid rows for requested cycle")
                report["models"][model_key]["stations"][str(station["stn"])] = {
                    "station": station, "status": "no_valid_rows",
                    "parse_stats": parse_stats, "rows": [],
                }
                print(f"  FAIL: no valid rows; parse={parse_stats}")
                continue

            for row in rows:
                row["grid_distance_km"] = round(
                    distance_km(station["lat"], station["lon"], row["grid_lat"], row["grid_lon"]), 3
                )
            cache_key = station["stn"]
            if cache_key not in asos_cache:
                try:
                    asos_cache[cache_key] = fetch_asos_hourly_rain(
                        session, key, station["stn"], tmfc
                    )
                except requests.RequestException as exc:
                    asos_cache[cache_key] = ({}, {"error": f"{type(exc).__name__}: {str(exc)[:160]}"})
            asos_rows, asos_meta = asos_cache[cache_key]
            observation_comparison = compare_with_asos(rows, asos_rows, tmfc)
            observation_comparison["asos_fetch"] = asos_meta
            print("  ASOS RN_DAY " + json.dumps(asos_meta, ensure_ascii=False))
            print("  ASOS COMPARISON " + json.dumps({\n                "raw_vs_cumulative": observation_comparison["raw_value_vs_observed_cumulative_since_issue"],\n                "delta_vs_interval": observation_comparison["adjacent_delta_vs_observed_interval_sum"],\n                "missing_cumulative": observation_comparison["missing_cumulative_matches"],\n                "missing_interval": observation_comparison["missing_interval_matches"],\n            }, ensure_ascii=False))
            nearest = min(row["grid_distance_km"] for row in rows)
            if nearest > model["distance_limit_km"]:
                failures.append(f"{model_key}/{station['stn']}: grid distance {nearest:.2f} km exceeds limit")
            deltas = []
            for previous, current in zip(rows, rows[1:]):
                delta = current["raw_value"] - previous["raw_value"]
                deltas.append({
                    "from_lead_hour": previous["lead_hour"],
                    "to_lead_hour": current["lead_hour"],
                    "lead_gap_hours": current["lead_hour"] - previous["lead_hour"],
                    "delta_raw_units": round(delta, 6),
                    "negative_delta": delta < -0.02,
                    "small_negative_delta": -0.02 <= delta < -0.005,
                })
            negative_count = sum(1 for item in deltas if item["negative_delta"])
            small_negative_count = sum(1 for item in deltas if item["small_negative_delta"])
            station_result = {
                "station": station, "status": "ok" if nearest <= model["distance_limit_km"] else "grid_distance_check",
                "grid_distance_km": nearest, "parse_stats": parse_stats,
                "rows": rows, "adjacent_differences_diagnostic_only": deltas,
                "asos_rn_comparison": observation_comparison,
                "summary": {
                    "row_count": len(rows), "first_lead": rows[0]["lead_hour"],
                    "last_lead": rows[-1]["lead_hour"],
                    "negative_adjacent_difference_count": negative_count,
                    "small_negative_adjacent_difference_count": small_negative_count,
                    "min_raw_value": min(row["raw_value"] for row in rows),
                    "max_raw_value": max(row["raw_value"] for row in rows),
                },
            }
            report["models"][model_key]["stations"][str(station["stn"])] = station_result
            print(f"  PASS rows={len(rows)} leads={rows[0]['lead_hour']}..{rows[-1]['lead_hour']} "
                  f"grid={nearest:.2f}km negative_adjacent_deltas={negative_count} "
                  f"small_negative_deltas={small_negative_count} "
                  f"raw_negative_values={sum(1 for row in rows if row['raw_value'] < 0)}")
            print("  LEAD / VALID(UTC) / RAW(" + model["unit"] + ") / DELTA(raw units; diagnostic only)")
            for index, row in enumerate(rows):
                delta_text = "—" if index == 0 else f'{deltas[index-1]["delta_raw_units"]:+.3f}'
                print(f'  {row["lead_hour"]:>3} / {row["valid_time_utc"]} / {row["raw_value"]:.3f} / {delta_text}')
            time.sleep(0.2)

    Path(args.output).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nREPORT: {args.output}")
    print("SEMANTICS STATUS: NOT DETERMINED. This run observes sequences only; it does not prove accumulation start/reset or hourly-increment rules.")
    print("No hourly rainfall values were generated and no ensemble inputs or weights were changed.")
    if failures:
        print("RESULT: FAILED — " + "; ".join(failures))
        return 1
    print("RESULT: PASS — raw precipitation sequences collected for all 12 model/station pairs.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
