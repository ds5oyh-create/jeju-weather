#!/usr/bin/env python3
"""Read-only access and precipitation-variable probe for KIM standardized NC APIs."""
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
        response = session.get(endpoint, params=params, timeout=(10, 60))
        body = response.text or ""
        lines = [line.rstrip() for line in body.splitlines() if line.strip()]
        return {
            "http_status": response.status_code,
            "reason": response.reason,
            "content_type": response.headers.get("Content-Type"),
            "body_prefix": body[:10000],
            "response_lines": lines[:60],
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
        {"api": "2.2.1 grid-point access", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "P",
                    "name": "T,q", "X": "50", "Y": "100"}},
        {"api": "2.2.2 latlon access", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIML", "nwp": "L010", "data": "P",
                    "name": "U,W", "lat": "38", "lon": "150"}},
        # Jeju-focused precipitation candidates. data=P selects the precipitation
        # field class; response headers verify the nearest model-grid location.
        {"api": "KIMG Jeju prec_acc", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "P",
                    "name": "prec_acc", "X": "1518", "Y": "1482", "level": "0"}},
        {"api": "KIMG Jeju RAIN candidate", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMG", "nwp": "NE57", "data": "P",
                    "name": "RAIN", "X": "1518", "Y": "1482", "level": "0"}},
        {"api": "KIML Jeju RAIN", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIML", "nwp": "L010", "data": "P",
                    "name": "RAIN", "lat": "33.5", "lon": "126.5", "level": "0"}},
        {"api": "KIML Jeju prec_acc candidate", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIML", "nwp": "L010", "data": "P",
                    "name": "prec_acc", "lat": "33.5", "lon": "126.5", "level": "0"}},
        # KIMR's published subdomain excludes Jeju; use an in-domain point
        # only to distinguish the regional model's variable naming.
        {"api": "KIMR in-domain RAIN", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMR", "nwp": "R030", "data": "P",
                    "name": "RAIN", "lat": "35.0", "lon": "127.0", "level": "0"}},
        {"api": "KIMR in-domain prec_acc candidate", "endpoint": POINT_ENDPOINT,
         "params": {**common, "group": "KIMR", "nwp": "R030", "data": "P",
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
            "response_lines": result.get("response_lines", [])[:12],
        }, ensure_ascii=False))
    Path(args.output).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("SUMMARY " + json.dumps([
        {"api": item["api"], "http_status": item.get("http_status"),
         "transport_error": item.get("transport_error")}
        for item in report["results"]
    ], ensure_ascii=False))
    print(f"REPORT: {args.output}")
    # Preserve diagnostic outcomes: non-200 responses are data, not script crashes.
    return 0 if all("http_status" in item for item in report["results"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
