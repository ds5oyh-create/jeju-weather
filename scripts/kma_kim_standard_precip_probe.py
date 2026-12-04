#!/usr/bin/env python3
"""Read-only probe of candidate KIM standardized precipitation variables.

Candidate names are hypotheses only. This script preserves the API response and
never converts values into hourly rainfall or changes production forecast inputs.
"""
import argparse
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/nph-kim_nc_pt_txt2_std"
POINT = {"name": "제주", "lat": 33.5141, "lon": 126.5297}
MODELS = [
    {"group": "KIMR", "nwp": "R030", "label": "regional"},
    {"group": "KIMG", "nwp": "NE57", "label": "global"},
    {"group": "KIML", "nwp": "L010", "label": "local"},
]
# Exact case is intentional: API docs state variable names are case-sensitive.
CANDIDATES = ["APCP", "ACPCP", "NCPCP", "RAIN", "prec_acc"]
LEADS = [0, 1, 3, 6, 12, 24, 48]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tmfc", default="2026120400")
    parser.add_argument("--output", default="kim_standard_precip_probe.json")
    args = parser.parse_args()
    if not re.fullmatch(r"\d{10}", args.tmfc):
        raise SystemExit("--tmfc must be UTC YYYYMMDDHH")
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        raise SystemExit("KMA_AUTH_KEY secret is missing")

    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-KIM-Standard-Precip-Probe/1.0"})
    report = {
        "schema_version": 1,
        "endpoint": ENDPOINT,
        "issue_cycle_utc": args.tmfc,
        "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "point": POINT,
        "models": MODELS,
        "candidate_variable_names": CANDIDATES,
        "forecast_leads_hours": LEADS,
        "interpretation": "API availability/schema probe only; variable semantics and units are NOT certified.",
        "results": [],
    }
    failures = 0
    for model in MODELS:
        for variable in CANDIDATES:
            for lead in LEADS:
                params = {
                    "group": model["group"], "nwp": model["nwp"], "data": "U",
                    "name": variable, "tmfc": args.tmfc, "hf": str(lead),
                    "disp": "A", "help": "1", "level": "0",
                    "lat": str(POINT["lat"]), "lon": str(POINT["lon"]),
                    "authKey": key,
                }
                result = {
                    "group": model["group"], "nwp": model["nwp"],
                    "variable_candidate": variable, "lead_hour": lead,
                }
                response = None
                error = None
                for attempt in range(1, 4):
                    try:
                        response = session.get(ENDPOINT, params=params, timeout=(10, 40))
                        response.raise_for_status()
                        break
                    except requests.RequestException as exc:
                        error = f"{type(exc).__name__}: {str(exc)[:180]}"
                        response = None
                        if attempt < 3:
                            time.sleep(2 * attempt)
                if response is None:
                    result.update({"status": "request_failed", "error": error})
                    failures += 1
                else:
                    body = response.text or ""
                    lines = [line.rstrip() for line in body.splitlines() if line.strip()]
                    result.update({
                        "status": "http_200",
                        "response_line_count": len(lines),
                        "header_lines": [line for line in lines if line.lstrip().startswith("#")][:30],
                        "data_lines": [line for line in lines if not line.lstrip().startswith("#")][:20],
                        "response_prefix": body[:12000],
                        "looks_like_error": any(
                            token in body.lower()
                            for token in ("error", "invalid", "not found", "no data", "잘못", "오류")
                        ),
                    })
                report["results"].append(result)
                print(json.dumps({
                    "model": model["group"], "variable": variable, "lead": lead,
                    "status": result["status"],
                    "lines": result.get("response_line_count", 0),
                }, ensure_ascii=False))
                time.sleep(0.12)

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    usable = sum(1 for x in report["results"] if x["status"] == "http_200" and x.get("data_lines"))
    print(f"PROBE_RESULT requests={len(report['results'])} usable_responses={usable} request_failures={failures}")
    print(f"REPORT: {out}")
    # API-level errors in HTTP 200 bodies are recorded for review; don't mislabel them as usable.
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
