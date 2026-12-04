#!/usr/bin/env python3
"""Read-only diagnostic for KMA's standardized KIM point API.

First checks the already-used KIM time-series endpoint as an auth control, then
checks one known precipitation variable against the standardized endpoint. The
candidate sweep runs only if that endpoint is accessible; HTTP error bodies are
preserved so permission failures cannot be mistaken for unknown variables.
"""
import argparse
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

STANDARD_ENDPOINT = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/nph-kim_nc_pt_txt2_std"
LEGACY_ENDPOINT = "https://apihub.kma.go.kr/api/typ06/url/nwp_nc_tser_down.php"
POINT = {"name": "제주", "lat": 33.5141, "lon": 126.5297}
MODELS = [
    {"group": "KIMR", "nwp": "R030"},
    {"group": "KIMG", "nwp": "NE57"},
    {"group": "KIML", "nwp": "L010"},
]
CANDIDATES = ["APCP", "ACPCP", "NCPCP", "RAIN", "prec_acc"]
LEADS = [0, 1, 3, 6, 12, 24, 48]


def request_record(session, endpoint, params):
    """Return status and a bounded response sample, including non-2xx bodies."""
    try:
        response = session.get(endpoint, params=params, timeout=(10, 40))
        body = response.text or ""
        lines = [line.rstrip() for line in body.splitlines() if line.strip()]
        return {
            "status_code": response.status_code,
            "reason": response.reason,
            "response_line_count": len(lines),
            "header_lines": [line for line in lines if line.lstrip().startswith("#")][:30],
            "data_lines": [line for line in lines if not line.lstrip().startswith("#")][:20],
            "response_body_prefix": body[:6000],
            "content_type": response.headers.get("Content-Type"),
            "looks_like_error": any(token in body.lower() for token in
                                    ("error", "invalid", "not found", "no data", "잘못", "오류", "forbidden")),
        }
    except requests.RequestException as exc:
        return {"request_exception": f"{type(exc).__name__}: {str(exc)[:500]}"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tmfc", default="2026120406")
    parser.add_argument("--output", default="kim_standard_precip_probe.json")
    args = parser.parse_args()
    if not re.fullmatch(r"\d{10}", args.tmfc):
        raise SystemExit("--tmfc must be UTC YYYYMMDDHH")
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        raise SystemExit("KMA_AUTH_KEY secret is missing")

    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-KIM-Standard-Precip-Probe/1.1"})
    report = {
        "schema_version": 2,
        "standard_endpoint": STANDARD_ENDPOINT,
        "legacy_control_endpoint": LEGACY_ENDPOINT,
        "issue_cycle_utc": args.tmfc,
        "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "point": POINT,
        "candidate_variable_names": CANDIDATES,
        "forecast_leads_hours": LEADS,
        "interpretation": "API access/schema diagnostic only; no variable semantics or units are certified.",
        "controls": {},
        "results": [],
    }

    # Confirm that the configured key still works on the established KIM API.
    legacy_params = {
        "group": "KIMR", "data": "U", "vars": "RAIN",
        "hf1": "0", "hf2": "1", "hf_int": "1", "tmfc": args.tmfc,
        "lon": f'{POINT["lon"]:.5f}', "lat": f'{POINT["lat"]:.5f}', "authKey": key,
    }
    report["controls"]["legacy_known_good_RAIN"] = request_record(session, LEGACY_ENDPOINT, legacy_params)

    # Check one known-good variable before spending time on the full candidate matrix.
    standard_params = {
        "group": "KIMR", "nwp": "R030", "data": "U", "name": "RAIN",
        "tmfc": args.tmfc, "hf": "0", "disp": "A", "help": "1",
        "level": "0", "lat": str(POINT["lat"]), "lon": str(POINT["lon"]),
        "authKey": key,
    }
    standard_control = request_record(session, STANDARD_ENDPOINT, standard_params)
    report["controls"]["standard_known_good_RAIN"] = standard_control

    # A 401/403 on the standard endpoint is an access/permission result, not a
    # variable-name result. Stop before repeating the same failure 104 times.
    code = standard_control.get("status_code")
    if code != 200:
        report["sweep_skipped_reason"] = (
            f"Standard endpoint control returned HTTP {code}; candidate variable names cannot be evaluated."
            if code is not None else "Standard endpoint control had a transport error; candidate sweep skipped."
        )
    else:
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
                    result.update(request_record(session, STANDARD_ENDPOINT, params))
                    report["results"].append(result)
                    print(json.dumps({
                        "model": model["group"], "variable": variable, "lead": lead,
                        "status_code": result.get("status_code"),
                        "exception": result.get("request_exception"),
                    }, ensure_ascii=False))
                    time.sleep(0.12)

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("CONTROL_RESULT " + json.dumps({
        "legacy_http": report["controls"]["legacy_known_good_RAIN"].get("status_code"),
        "standard_http": code,
        "sweep_requests": len(report["results"]),
        "sweep_skipped_reason": report.get("sweep_skipped_reason"),
    }, ensure_ascii=False))
    print(f"REPORT: {out}")
    # 401/403 are valid diagnostic outcomes (credentials/access not enabled), not script crashes.
    return 0 if code in (200, 401, 403) else 1


if __name__ == "__main__":
    raise SystemExit(main())
