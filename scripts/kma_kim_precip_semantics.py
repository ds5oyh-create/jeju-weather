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
    {"group": "KIMG", "var": "prec_acc", "unit": "kg/m2", "hf2": 48, "hf_int": 1, "distance_limit_km": 15.0},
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

def fetch_asos_rain_observations(session, key, station_id, cycle_utc):
    """Read ASOS RN with IR quality flag; RN is 3-hourly in Nov-Mar, hourly otherwise."""
    cycle = datetime.strptime(cycle_utc, "%Y%m%d%H").replace(tzinfo=timezone.utc)
    start_kst = (cycle + timedelta(hours=9)).strftime("%Y%m%d%H%M")
    requested_end = cycle + timedelta(hours=57)
    now_utc = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    end_utc = min(requested_end, now_utc)
    end_kst = end_utc.astimezone(timezone(timedelta(hours=9))).strftime("%Y%m%d%H%M")
    if end_utc < cycle:
        return {}, {"records": 0, "reason": "issue_cycle_not_yet_observed",
                    "tm1_kst": start_kst, "tm2_kst": end_kst}
    params = {"tm1": start_kst, "tm2": end_kst, "stn": str(station_id),
              "help": "1", "disp": "0", "authKey": key}
    response = None
    for attempt in range(3):
        try:
            response = session.get(ASOS_ENDPOINT, params=params, timeout=(10, 55))
            response.raise_for_status()
            break
        except requests.RequestException:
            if attempt >= 2:
                raise
            time.sleep(2 * (attempt + 1))
    response_lines = (response.text or "").splitlines()
    header_samples = [line.strip() for line in response_lines
                      if line.strip().startswith("#") and re.search(r"RN|IR|강수", line, re.I)][:12]
    observations = {}
    malformed = 0
    skipped = 0
    ir_counts = {"ir_1_or_2_precipitation_record": 0, "ir_3_zero_or_missing": 0, "ir_4_missing": 0, "other_ir": 0}
    raw_samples = []
    for line in response_lines:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) <= 44 or not re.fullmatch(r"\d{12}", fields[0]):
            malformed += 1
            continue
        if fields[1] != str(station_id):
            continue
        if len(raw_samples) < 2:
            raw_samples.append(line)
        try:
            stamp = datetime.strptime(fields[0], "%Y%m%d%H%M")
            rn = float(fields[15])  # ASOS RN, field 16
            ir = int(float(fields[44]))  # ASOS IR, field 45
        except (ValueError, IndexError):
            malformed += 1
            continue
        if stamp.minute != 0:
            skipped += 1
            continue
        interval_hours = 3 if stamp.month in (11, 12, 1, 2, 3) else 1
        if interval_hours == 3 and stamp.hour % 3 != 0:
            skipped += 1
            continue
        if ir in (1, 2):
            # KMA APIHub header: IR=1 is included in Section 1; IR=2 in Section 3.
            # Both indicate a precipitation record is present; do not infer manual/automatic origin.
            ir_counts["ir_1_or_2_precipitation_record"] += 1
            if not (math.isfinite(rn) and 0 <= rn < 1.0e19):
                skipped += 1
                continue
            rain_mm = rn
        elif ir == 3:
            # KMA defines IR=3 as no precipitation. A valid zero is dry; sentinel/negative is missing:
            # a valid zero is dry; sentinel/negative values are missing, not zero.
            ir_counts["ir_3_zero_or_missing"] += 1
            if not (math.isfinite(rn) and 0 <= rn < 1.0e19):
                skipped += 1
                continue
            rain_mm = rn
        else:
            if ir == 4:
                ir_counts["ir_4_missing"] += 1
            else:
                ir_counts["other_ir"] += 1
            skipped += 1
            continue
        observations[stamp.strftime("%Y%m%d%H")] = {
            "rn_mm": round(rain_mm, 3), "interval_hours": interval_hours, "ir": ir,
        }
    return observations, {
        "records": len(observations), "malformed": malformed, "skipped": skipped,
        "ir_quality_counts": ir_counts,
        "quality_rule": "KMA APIHub header: accept valid RN for IR=1 (Section 1 precipitation record) and IR=2 (Section 3 precipitation record); for IR=3 (no precipitation), accept only a valid nonnegative RN value (zero remains dry; negative/sentinel is missing); exclude IR=4 (missing) and other codes",
        "tm1_kst": start_kst, "tm2_kst": end_kst,
        "source_field": "ASOS RN with IR quality flag",
        "winter_interval_hours": 3, "other_season_interval_hours": 1,
        "raw_row_samples": raw_samples, "header_samples": header_samples,
    }

def compare_with_asos(rows, observations, cycle_utc, model_step_hours):
    """Compare alternate KIM accumulation hypotheses with valid ASOS RN intervals."""
    by_lead = {row["lead_hour"]: row for row in rows}
    cumulative_pairs = []
    interval_pairs = []
    missing_cumulative = 0
    missing_interval = 0
    matched_observations = 0
    for row in rows:
        lead = row["lead_hour"]
        if lead <= 0:
            continue
        valid_utc = datetime.strptime(row["valid_time_utc"], "%Y%m%d%H").replace(tzinfo=timezone.utc)
        valid_kst = valid_utc + timedelta(hours=9)
        obs = observations.get(valid_kst.strftime("%Y%m%d%H"))
        if not obs:
            continue
        matched_observations += 1
        gap = obs["interval_hours"]
        previous = by_lead.get(lead - gap)
        if previous is not None:
            cumulative_delta = row["raw_value"] - previous["raw_value"]
            cumulative_pairs.append((cumulative_delta, obs["rn_mm"], gap))
        else:
            missing_cumulative += 1
        if model_step_hours == 1:
            step_rows = [by_lead.get(h) for h in range(lead - gap + 1, lead + 1)]
            if all(step_rows):
                interval_total = sum(item["raw_value"] for item in step_rows)
                interval_pairs.append((interval_total, obs["rn_mm"], gap))
            else:
                missing_interval += 1
        elif model_step_hours == gap:
            interval_pairs.append((row["raw_value"], obs["rn_mm"], gap))
        else:
            missing_interval += 1

    def stats(pairs):
        if not pairs:
            return {"n": 0, "mae_mm": None, "bias_mm": None,
                    "forecast_sum_mm": None, "observed_sum_mm": None}
        errors = [forecast - observed for forecast, observed, _ in pairs]
        return {
            "n": len(pairs),
            "mae_mm": round(sum(abs(e) for e in errors) / len(errors), 4),
            "bias_mm": round(sum(errors) / len(errors), 4),
            "forecast_sum_mm": round(sum(x[0] for x in pairs), 4),
            "observed_sum_mm": round(sum(x[1] for x in pairs), 4),
        }
    return {
        "interpretation": "exploratory only; no accumulation rule is certified",
        "cumulative_delta_vs_ASOS_RN_interval": stats(cumulative_pairs),
        "interval_sum_vs_ASOS_RN_interval": stats(interval_pairs),
        "matched_ASOS_intervals": matched_observations,
        "missing_cumulative_matches": missing_cumulative,
        "missing_interval_matches": missing_interval,
        "ASOS_RN_interval_hours": sorted({obs["interval_hours"] for obs in observations.values()}),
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
                    asos_cache[cache_key] = fetch_asos_rain_observations(
                        session, key, station["stn"], tmfc
                    )
                except requests.RequestException as exc:
                    asos_cache[cache_key] = ({}, {"error": f"{type(exc).__name__}: {str(exc)[:160]}"})
            asos_rows, asos_meta = asos_cache[cache_key]
            observation_comparison = compare_with_asos(rows, asos_rows, tmfc, model["hf_int"])
            observation_comparison["asos_fetch"] = asos_meta
            print("  ASOS RN " + json.dumps(asos_meta, ensure_ascii=False))
            print("  ASOS COMPARISON " + json.dumps({
                "cumulative_delta": observation_comparison["cumulative_delta_vs_ASOS_RN_interval"],
                "interval_sum": observation_comparison["interval_sum_vs_ASOS_RN_interval"],
                "missing_cumulative": observation_comparison["missing_cumulative_matches"],
                "missing_interval": observation_comparison["missing_interval_matches"],
            }, ensure_ascii=False))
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
