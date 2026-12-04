#!/usr/bin/env python3
"""Read-only access and precipitation-variable probe for KIM standardized NC APIs."""
import argparse
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/"
POINT_ENDPOINT = BASE + "nph-kim_nc_pt_txt2_std"
AREA_ENDPOINT = BASE + "nph-kim_nc_xy_txt2_std"


def capture(session, endpoint, params):
    try:
        response = session.get(endpoint, params=params, timeout=(10, 60))
        body = response.text or ""
        lines = [line.rstrip() for line in body.splitlines() if line.strip()]
        error_lines = [line for line in lines if re.search(r"#\s*ERROR\s*:", line, re.IGNORECASE)]
        value_lines = [
            line for line in lines
            if re.match(r"^\s*\d{10}\s+\d{10}\s+\d+\s+", line)
        ]
        return {
            "http_status": response.status_code,
            "reason": response.reason,
            "content_type": response.headers.get("Content-Type"),
            "body_prefix": body[:10000],
            "response_lines": lines[:60],
            "api_errors": error_lines,
            "value_row_count": len(value_lines),
            "variable_data_ok": response.status_code == 200 and not error_lines and bool(value_lines),
        }
    except requests.RequestException as exc:
        return {"transport_error": f"{type(exc).__name__}: {str(exc)[:500]}"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tmfc", default="2026120400")
    parser.add_argument("--output", default="kim_standard_precip_probe.json")
    args = parser.parse_args()
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        raise SystemExit("KMA_AUTH_KEY secret is missing")

    common = {"tmfc": args.tmfc, "hf": "0", "disp": "A", "help": "1", "authKey": key}
    tests = [
        # Four official API Hub examples: independently recheck access.
        {"api": "2.1.1 whole domain access", "endpoint": AREA_ENDPOINT,
         "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "U",
                    "name": "t2m", "map": "F", "level": "0"}},
        {"api": "2.1.2 sub-grid access", "endpoint": AREA_ENDPOINT,
         "params": {**common, "group": "KIMR", "nwp": "R030", "data": "P",
                    "name": "U", "map": "S", "sub": "300,300,600,500", "level": "500"}},
        {"api": "2.2.1 grid-point access (Jeju)", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "U",
                    "name": "prec_acc", "X": "1518", "Y": "1482", "level": "0"}},
        {"api": "2.2.2 latlon access (Jeju)", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIML", "nwp": "L010", "data": "U",
                    "name": "RAIN", "lat": "33.5", "lon": "126.5", "level": "0"}},
        # Jeju-focused precipitation candidates. data=U selects single-level
        # field class; response headers verify the nearest model-grid location.
        {"api": "KIMG Jeju prec_acc", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "U",
                    "name": "prec_acc", "X": "1518", "Y": "1482", "level": "0"}},
        {"api": "KIMG Jeju RAIN candidate", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "U",
                    "name": "RAIN", "X": "1518", "Y": "1482", "level": "0"}},
        {"api": "KIML Jeju RAIN", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIML", "nwp": "L010", "data": "U",
                    "name": "RAIN", "lat": "33.5", "lon": "126.5", "level": "0"}},
        {"api": "KIML Jeju prec_acc candidate", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIML", "nwp": "L010", "data": "U",
                    "name": "prec_acc", "lat": "33.5", "lon": "126.5", "level": "0"}},
        # KIMR's published subdomain excludes Jeju; use an in-domain point
        # only to distinguish the regional model's variable naming.
        {"api": "KIMR in-domain RAIN", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMR", "nwp": "R030", "data": "U",
                    "name": "RAIN", "lat": "35.0", "lon": "127.0", "level": "0"}},
        {"api": "KIMR in-domain prec_acc candidate", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMR", "nwp": "R030", "data": "U",
                    "name": "prec_acc", "lat": "35.0", "lon": "127.0", "level": "0"}},
    ]

    session = requests.Session()
    session.headers["User-Agent"] = "JejuWeather-KIM-Standardized-Precip-Probe/1.0"
    report = {
        "schema_version": 2,
        "tmfc_utc": args.tmfc,
        "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "note": "Read-only API access and candidate variable checks. Candidate success does not establish accumulation semantics.",
        "results": [],
    }
    for test in tests:
        result = {"api": test["api"], "endpoint": test["endpoint"]}
        result.update(capture(session, test["endpoint"], test["params"]))
        report["results"].append(result)
        print(json.dumps({
            "api": result["api"],
            "http_status": result.get("http_status"),
            "transport_error": result.get("transport_error"),
            "variable_data_ok": result.get("variable_data_ok"),
            "api_errors": result.get("api_errors", []),
            "value_row_count": result.get("value_row_count"),
            "response_lines": result.get("response_lines", [])[:18],
        }, ensure_ascii=False))
    Path(args.output).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SUMMARY " + json.dumps([
        {"api": item["api"], "http_status": item.get("http_status"),
         "variable_data_ok": item.get("variable_data_ok"), "value_row_count": item.get("value_row_count"), "api_errors": item.get("api_errors", []), "transport_error": item.get("transport_error")}
        for item in report["results"]
    ], ensure_ascii=False))
    print(f"REPORT: {args.output}")
    # Fail on missing precipitation variables, not merely on HTTP transport.
    candidates = [item for item in report["results"] if item["api"] in {
        "KIMG Jeju prec_acc", "KIML Jeju RAIN", "KIMR in-domain RAIN"
    }]
    return 0 if all(item.get("variable_data_ok") for item in candidates) else 1


if __name__ == "__main__":
    raise SystemExit(main())
