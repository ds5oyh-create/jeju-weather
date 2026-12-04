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
        "schema_version": 3,
        "tmfc_utc": args.tmfc,
        "collected_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "note": "Read-only API access, candidate variable checks, and forecast-lead sequence snapshots. Lead values alone do not establish reset semantics.",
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
    # Compare the same grid point across forecast leads to investigate whether
    # these fields are accumulated from initialization or reset within the run.
    # This is diagnostic only: decreases can indicate a reset, but must be
    # interpreted together with valid times and the model's documented semantics.
    lead_models = [
        {"group": "KIMG", "nwp": "NE57", "name": "prec_acc", "unit": "kg/m2",
         "location": {"X": "1518", "Y": "1482"}},
        {"group": "KIML", "nwp": "L010", "name": "RAIN", "unit": "mm",
         "location": {"lat": "33.5", "lon": "126.5"}},
        {"group": "KIMR", "nwp": "R030", "name": "RAIN", "unit": "mm",
         "location": {"lat": "35.0", "lon": "127.0"}},
    ]
    report["lead_series"] = []
    for model in lead_models:
        series = {"group": model["group"], "nwp": model["nwp"],
                  "variable": model["name"], "unit": model["unit"], "points": []}
        for lead in (0, 1, 3, 6, 12, 24):
            params = {**common, "hf": str(lead), "group": model["group"],
                      "nwp": model["nwp"], "data": "U", "name": model["name"],
                      "level": "0", **model["location"]}
            result = capture(session, POINT_ENDPOINT, params)
            rows = [line for line in result.get("response_lines", [])
                    if re.match(r"^\\s*\\d{10}\\s+\\d{10}\\s+\\d+\\s+", line)]
            parsed = []
            for line in rows:
                match = re.match(
                    r"^\\s*(\\d{10})\\s+(\\d{10})\\s+\\d+\\s+\\d+\\s+([-+0-9.eE]+)\\s+(.+?)\\s*$",
                    line,
                )
                if match:
                    try:
                        value = float(match.group(3))
                    except ValueError:
                        continue
                    parsed.append({"tmfc": match.group(1), "tmef": match.group(2),
                                   "value": value, "name_unit": match.group(4)})
            point = {"forecast_hour": lead, "http_status": result.get("http_status"),
                     "transport_error": result.get("transport_error"),
                     "api_errors": result.get("api_errors", []), "rows": parsed}
            series["points"].append(point)
            print(json.dumps({"lead_series": model["group"], "hf": lead,
                              "http_status": point["http_status"],
                              "api_errors": point["api_errors"], "rows": parsed}, ensure_ascii=False))
        values = [p["rows"][0]["value"] if p["rows"] else None for p in series["points"]]
        series["values_by_hf"] = dict(zip((0, 1, 3, 6, 12, 24), values))
        series["consecutive_sample_deltas"] = [
            None if a is None or b is None else round(b - a, 6)
            for a, b in zip(values, values[1:])
        ]
        report["lead_series"].append(series)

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
