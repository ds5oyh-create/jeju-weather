#!/usr/bin/env python3
"""Read-only access probe for all four KIM standardized NC API products."""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/"
POINT_ENDPOINT = BASE + "nph-kim_nc_pt_txt2_std"
AREA_ENDPOINT = BASE + "nph-kim_nc_xy_txt2_std"


def capture(session, endpoint, params):
    try:
        response = session.get(endpoint, params=params, timeout=(10, 45))
        body = response.text or ""
        return {
            "http_status": response.status_code,
            "reason": response.reason,
            "content_type": response.headers.get("Content-Type"),
            "body_prefix": body[:5000],
            "response_lines": [line.rstrip() for line in body.splitlines() if line.strip()][:35],
        }
    except requests.RequestException as exc:
        return {"transport_error": f"{type(exc).__name__}: {str(exc)[:500]}"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tmfc", default="2026120400")
    parser.add_argument("--output", default="kim_standard_api_access_probe.json")
    args = parser.parse_args()
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        raise SystemExit("KMA_AUTH_KEY secret is missing")

    common = {"tmfc": args.tmfc, "hf": "0", "disp": "A", "help": "1", "authKey": key}
    # These four requests follow the four official API Hub examples. The
    # variable/coordinate choices are access probes, not precipitation claims.
    tests = [
        {
            "api": "2.1.1 whole domain",
            "endpoint": AREA_ENDPOINT,
            "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "U",
                       "name": "t2m", "map": "F", "level": "0"},
        },
        {
            "api": "2.1.2 sub-grid area",
            "endpoint": AREA_ENDPOINT,
            "params": {**common, "group": "KIMR", "nwp": "R030", "data": "P",
                       "name": "U", "map": "S", "sub": "300,300,600,500", "level": "500"},
        },
        {
            "api": "2.2.1 arbitrary grid point",
            "endpoint": POINT_ENDPOINT,
            "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "P",
                       "name": "T,q", "X": "50", "Y": "100"},
        },
        {
            "api": "2.2.2 arbitrary latitude/longitude",
            "endpoint": POINT_ENDPOINT,
            "params": {**common, "group": "KIML", "nwp": "L010", "data": "P",
                       "name": "U,W", "lat": "38", "lon": "150"},
        },
    ]

    session = requests.Session()
    session.headers["User-Agent"] = "JejuWeather-KIM-API-Access-Probe/1.0"
    report = {
        "schema_version": 1,
        "tmfc_utc": args.tmfc,
        "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "note": "Four official API examples are checked independently. HTTP access results do not certify variable semantics.",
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
            "body_prefix": result.get("body_prefix", "")[:500],
        }, ensure_ascii=False))
    Path(args.output).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SUMMARY " + json.dumps([
        {"api": item["api"], "http_status": item.get("http_status"),
         "transport_error": item.get("transport_error")}
        for item in report["results"]
    ], ensure_ascii=False))
    print(f"REPORT: {args.output}")
    # A 401/403 is a recorded access result, not a diagnostic-script crash.
    return 0 if all("http_status" in item for item in report["results"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
