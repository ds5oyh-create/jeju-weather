#!/usr/bin/env python3
"""Verify archived KIM API 30 forecasts against direct KMA ASOS observations.

This is a read-only evaluation path. It never changes ensemble weights.
Forecast valid times are converted UTC -> KST and joined exactly to the
hourly ASOS observations persisted by app.py in jeju_cumulative_weights_v8.json.
"""
import csv
import json
import math
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("jeju_weather_data")
KIM_DIR = ROOT / "kim_forecasts"
WEIGHTS_FILE = ROOT / "jeju_cumulative_weights_v8.json"
OUT_JSON = KIM_DIR / "kim_verification_latest.json"
OUT_CSV = KIM_DIR / "kim_verification_summary.csv"
STATIONS = {"184": "제주", "185": "고산", "188": "성산", "189": "서귀포"}
MODELS = ("KIMR", "KIMG", "KIML")
KST = timezone(timedelta(hours=9))


def safe_float(value):
    try:
        x = float(value)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def metrics(values):
    if not values:
        return {"n": 0, "mae_c": None, "rmse_c": None, "bias_c": None}
    errors = [x["forecast_c"] - x["observed_c"] for x in values]
    return {
        "n": len(errors),
        "mae_c": round(sum(abs(e) for e in errors) / len(errors), 3),
        "rmse_c": round(math.sqrt(sum(e * e for e in errors) / len(errors)), 3),
        "bias_c": round(sum(errors) / len(errors), 3),
    }


def main():
    if not WEIGHTS_FILE.exists():
        print("KIM VERIFY SKIPPED: ASOS hourly observation history not found.")
        return 0
    history = json.loads(WEIGHTS_FILE.read_text(encoding="utf-8"))
    obs = defaultdict(dict)
    for station_id, station_name in STATIONS.items():
        region = history.get(station_name, {})
        for day, records in region.get("hourly_history", {}).items():
            for record in records:
                ts = record.get("time")
                temp = safe_float(record.get("obs_temp"))
                if ts and temp is not None:
                    obs[station_id][ts] = temp

    now_kst = datetime.now(KST).replace(tzinfo=None)
    paired = defaultdict(list)
    archive_files = sorted(KIM_DIR.glob("kim_temperature_????????.json"))
    for fp in archive_files:
        try:
            payload = json.loads(fp.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        issue = payload.get("issue_time_utc")
        if not issue:
            continue
        for model in MODELS:
            for station_id, entry in payload.get("models", {}).get(model, {}).items():
                if station_id not in STATIONS:
                    continue
                for row in entry.get("rows", []):
                    valid_utc = row.get("valid_time_utc")
                    forecast = safe_float(row.get("temperature_c"))
                    lead = row.get("lead_hour")
                    if forecast is None or not valid_utc:
                        continue
                    try:
                        valid = datetime.strptime(valid_utc, "%Y%m%d%H").replace(tzinfo=timezone.utc)
                        valid_kst = valid.astimezone(KST).replace(tzinfo=None)
                        issue_dt = datetime.strptime(issue, "%Y%m%d%H").replace(tzinfo=timezone.utc)
                        lead = int(lead)
                    except (ValueError, TypeError):
                        continue
                    if valid_kst > now_kst:
                        continue
                    obs_temp = obs[station_id].get(valid_kst.strftime("%Y-%m-%d %H:%M"))
                    if obs_temp is None:
                        continue
                    paired[(model, station_id, "all")].append({
                        "forecast_c": forecast, "observed_c": obs_temp,
                        "lead_hour": lead, "issue_time_utc": issue,
                        "valid_time_kst": valid_kst.strftime("%Y-%m-%d %H:%M"),
                    })
                    band = "lead_00_06h" if lead <= 6 else ("lead_07_24h" if lead <= 24 else "lead_25_48h")
                    paired[(model, station_id, band)].append({
                        "forecast_c": forecast, "observed_c": obs_temp,
                        "lead_hour": lead, "issue_time_utc": issue,
                        "valid_time_kst": valid_kst.strftime("%Y-%m-%d %H:%M"),
                    })

    summaries = []
    for model in MODELS:
        for station_id, station_name in STATIONS.items():
            for band in ("all", "lead_00_06h", "lead_07_24h", "lead_25_48h"):
                rows = paired[(model, station_id, band)]
                summaries.append({
                    "model": model, "station_id": int(station_id),
                    "station": station_name, "lead_band": band, **metrics(rows),
                })

    total_pairs = sum(len(paired[(m, s, "all")]) for m in MODELS for s in STATIONS)
    report = {
        "schema_version": 1,
        "generated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "observation_source": "app.py direct KMA ASOS hourly_history (obs_temp)",
        "matching": "exact valid-time join after UTC-to-KST conversion; future valid times excluded",
        "units": "degC",
        "archive_files_scanned": len(archive_files),
        "matched_pairs_total": total_pairs,
        "minimum_pairs_for_interpretation": 48,
        "ensemble_changed": False,
        "status": "insufficient_samples" if total_pairs < 48 else "evaluated",
        "summaries": summaries,
        "note": "Read-only verification. Do not promote KIM into ensemble weights from this report alone.",
    }
    KIM_DIR.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    with OUT_CSV.open("w", newline="", encoding="utf-8-sig") as f:
        fields = ["model", "station_id", "station", "lead_band", "n", "mae_c", "rmse_c", "bias_c"]
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(summaries)
    print(f"KIM VERIFY: {report['status']} | matched model-station pairs={total_pairs}")
    print(f"Saved: {OUT_JSON}")
    print(f"Saved: {OUT_CSV}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
