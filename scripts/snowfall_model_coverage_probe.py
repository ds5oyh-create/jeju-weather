#!/usr/bin/env python3
"""Read-only snowfall/snow-depth coverage probe for Jeju forecast models.

This diagnostic does not write production caches, scores, snapshots, or weights.
It tests each Open-Meteo model independently, NASA GEOS-FP land fields, and
discovers KIM snow-variable identifiers from the official KMA variable PDF
before probing the KIMR/KIMG/KIML point API.
"""
import json
import os
import re
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

KST = timezone(timedelta(hours=9))
OUT = Path("snowfall_diagnostic_report.json")
STATIONS = [
    ("삿포로", 43.0618, 141.3545),
    ("아사히카와", 43.7706, 142.3650),
    ("굿찬", 42.9017, 140.7589),
    ("왓카나이", 45.4156, 141.6730),
    ("제주_대조", 33.5141, 126.5297),
]
OPEN_METEO_MODELS = [
    "ecmwf_ifs025", "ecmwf_ifs", "ecmwf_aifs025_single", "gfs_seamless",
    "icon_seamless", "ukmo_seamless", "jma_seamless", "cma_grapes_global",
    "meteofrance_seamless", "gem_seamless",
]
KIM_MODELS = [
    ("KIMR", "R030"), ("KIMG", "NE57"), ("KIML", "L010"),
]
KIM_PDF = (
    "https://apihub.kma.go.kr/getAttachFile.do?"
    "fileName=%ED%95%9C%EA%B5%AD%ED%98%95+%EC%88%98%EC%B9%98%EB%AA%A8%EB%8D%B8"
    "%28KIM%29+%EB%B3%80%EC%88%98%EC%A0%95%EB%B3%B4.pdf"
)
KIM_POINT = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/nph-kim_nc_pt_txt2_std"
NASA_BASE = "https://opendap.nccs.nasa.gov/dods/GEOS-5/fp/0.25_deg/fcast"

def record(section, **kwargs):
    print(json.dumps({"section": section, **kwargs}, ensure_ascii=False), flush=True)

def probe_open_meteo(session, report):
    variables = [
        "snowfall", "snow_depth", "snowfall_probability",
        "precipitation_type", "freezing_level_height",
    ]
    for model in OPEN_METEO_MODELS:
        for name, lat, lon in STATIONS:
            params = {
                "latitude": lat, "longitude": lon,
                "hourly": ",".join(variables),
                "models": model, "timezone": "Asia/Seoul",
                "past_days": 1, "forecast_days": 2,
            }
            item = {"model": model, "station": name}
            try:
                response = session.get(
                    "https://api.open-meteo.com/v1/forecast",
                    params=params, timeout=(8, 25),
                )
                item["http_status"] = response.status_code
                if response.status_code == 200:
                    data = response.json()
                    hourly = data.get("hourly", {})
                    units = data.get("hourly_units", {})
                    item["timezone"] = data.get("timezone")
                    item["fields"] = {}
                    for var in variables:
                        vals = hourly.get(var)
                        valid = [v for v in (vals or []) if isinstance(v, (int, float))]
                        item["fields"][var] = {
                            "present": var in hourly,
                            "valid_count": len(valid),
                            "total_count": len(vals) if isinstance(vals, list) else 0,
                            "unit": units.get(var),
                            "min": min(valid) if valid else None,
                            "max": max(valid) if valid else None,
                        }
                else:
                    item["error"] = response.text[:300]
            except Exception as exc:
                item["error"] = f"{type(exc).__name__}: {str(exc)[:220]}"
            report["open_meteo"].append(item)
            record("open_meteo", **item)
            time.sleep(0.25)

def parse_kim_variables(pdf_bytes):
    try:
        from pypdf import PdfReader
        import io
        reader = PdfReader(io.BytesIO(pdf_bytes))
        text = "\n".join(page.extract_text() or "" for page in reader.pages)
    except Exception as exc:
        return [], "", f"{type(exc).__name__}: {exc}"
    lines = text.splitlines()
    hits = []
    # Keep full nearby context; identifier extraction is conservative and logged.
    for i, line in enumerate(lines):
        if re.search(r"적설|신적설|강설|snow.?depth|snowfall|snow mass", line, re.I):
            context = " | ".join(x.strip() for x in lines[max(0, i-1):min(len(lines), i+2)] if x.strip())
            hits.append(context[:500])
    candidates = set()
    # KMA's PDF places the variable identifier after its English description,
    # e.g. "Large scale snowfall amount snowl_acc surface" and "Snow Depth snowd surface".
    for line in lines:
        if re.search(r"snowfall|snow depth|snow amount|강설|적설|신적설", line, re.I):
            for match in re.finditer(r"\b(snow[a-z0-9_]{0,19})\s+surface\b", line, re.I):
                candidates.add(match.group(1))
    return sorted(candidates), "\n".join(hits[:50]), None

def probe_kim(session, report):
    key = os.environ.get("KMA_AUTH_KEY", "").strip()
    if not key:
        report["kim"]["status"] = "SKIPPED_NO_KMA_AUTH_KEY"
        record("kim", status=report["kim"]["status"])
        return
    try:
        pdf = session.get(KIM_PDF, timeout=(10, 40))
        pdf.raise_for_status()
        candidates, context, parse_error = parse_kim_variables(pdf.content)
        report["kim"]["pdf_http_status"] = pdf.status_code
        report["kim"]["variable_context"] = context
        report["kim"]["pdf_parse_error"] = parse_error
        report["kim"]["candidate_variables"] = candidates
    except Exception as exc:
        report["kim"]["status"] = "OFFICIAL_VARIABLE_PDF_FETCH_FAILED"
        report["kim"]["error"] = f"{type(exc).__name__}: {str(exc)[:250]}"
        record("kim", **report["kim"])
        return
    record("kim_variable_reference", candidates=candidates, context=context[:4000], parse_error=parse_error)
    if not candidates:
        report["kim"]["status"] = "VARIABLE_CODES_NOT_EXTRACTED_MANUAL_REVIEW_REQUIRED"
        record("kim", status=report["kim"]["status"])
        return

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    latest = now.replace(hour=(now.hour // 6) * 6)
    cycles = [(latest - timedelta(hours=6 * i)).strftime("%Y%m%d%H") for i in range(3)]
    kim_locations = {
        "KIMR": ("제주", 33.3868, 126.8802),
        "KIMG": ("굿찬", 42.9017, 140.7589),
        "KIML": ("제주", 33.3868, 126.8802),
    }
    # KMA model metadata also publishes the standard GRIB-style aliases SNOD/SNOC/SNOL.
    # Test these alongside the descriptive NC names found in the PDF; case is significant.
    candidates = sorted(set(candidates) | {"SNOD", "SNOC", "SNOL"})
    report["kim"]["candidate_variables_tested"] = candidates
    record("kim_variable_candidates_tested", candidates=candidates)
    for model, nwp in KIM_MODELS:
        station, lat, lon = kim_locations[model]
        for variable in candidates:
            item = {"model": model, "nwp": nwp, "variable": variable, "station": station}
            for cycle in cycles:
                params = {
                    "group": model, "nwp": nwp, "data": "U", "name": variable,
                    "tmfc": cycle, "hf": "0", "disp": "A", "help": "1",
                    "lat": str(lat), "lon": str(lon), "authKey": key,
                }
                try:
                    response = session.get(KIM_POINT, params=params, timeout=(10, 35))
                    body = response.text or ""
                    valid_rows = []
                    for line in body.splitlines():
                        # Standard KIM point rows are: tmfc tmef [integer metadata...]
                        # value name/unit. Match the same layout used by the
                        # validated precipitation probe; do not interpret the
                        # valid-time field as a forecast lead.
                        match = re.match(
                            r"^\s*(\d{10})\s+(\d{10})\s+\d+\s+\d+\s+([-+0-9.eE]+)\s+(.+?)\s*$",
                            line,
                        )
                        if not match or line.lstrip().startswith("#"):
                            continue
                        try:
                            row_cycle, valid_time = match.group(1), match.group(2)
                            value = float(match.group(3))
                        except (ValueError, OverflowError):
                            continue
                        if (row_cycle == cycle and re.fullmatch(r"\d{10}", valid_time)
                            and abs(value) < 1.0e19):
                            valid_rows.append(value)
                    nonempty_lines = [line.strip() for line in body.splitlines() if line.strip()]
                    data_like_lines = [
                        line for line in nonempty_lines
                        if re.match(r"^\s*\d{8,14}\s+", line)
                    ]
                    error_lines = [
                        line for line in nonempty_lines
                        if re.search(r"#\s*(ERROR|WARNING)\s*:", line, re.I)
                    ]
                    attempt = {
                        "cycle_utc": cycle, "http_status": response.status_code,
                        "body_preview": body[:500],
                        "response_line_count": len(nonempty_lines),
                        "data_like_line_count": len(data_like_lines),
                        "data_line_samples": data_like_lines[:12],
                        "error_lines": error_lines[:12],
                        "valid_row_count": len(valid_rows),
                        "sample_values": valid_rows[:5],
                        "value_min": min(valid_rows) if valid_rows else None,
                        "value_max": max(valid_rows) if valid_rows else None,
                    }
                    item.setdefault("attempts", []).append(attempt)
                    if valid_rows:
                        item["selected_cycle_utc"] = cycle
                        item["valid_row_count"] = len(valid_rows)
                        item["value_min"] = min(valid_rows)
                        item["value_max"] = max(valid_rows)
                        item["valid_payload_hint"] = True
                        break
                    # An explicit missing-variable response is model/field metadata,
                    # not a transient cycle-availability failure. Do not retry older cycles.
                    if re.search(r"variable\s+not\s+found|unknown\s+variable|invalid\s+variable", body, re.I):
                        item["variable_not_found"] = True
                        item["failed_cycle_utc"] = cycle
                        break
                except Exception as exc:
                    item.setdefault("attempts", []).append({
                        "cycle_utc": cycle, "error": f"{type(exc).__name__}: {str(exc)[:220]}"
                    })
                time.sleep(0.5)
            item.setdefault("valid_payload_hint", False)
            report["kim"]["probes"].append(item)
            record("kim_probe", **item)
    report["kim"]["cycle_candidates"] = cycles
    report["kim"]["status"] = "PROBED" if report["kim"]["probes"] else "NO_PROBES"


def probe_kimg_snow_leads(session, report):
    """Read-only KIMG Hokkaido snow time series at several forecast leads."""
    snowd_probe = next(
        (x for x in report.get("kim", {}).get("probes", [])
         if x.get("model") == "KIMG" and x.get("variable") == "snowd"
         and x.get("valid_payload_hint")),
        None,
    )
    if not snowd_probe:
        report["kim"]["lead_series_status"] = "SKIPPED_NO_VALID_KIMG_SNOWD_CYCLE"
        record("kim_lead_series", status=report["kim"]["lead_series_status"])
        return
    cycle = snowd_probe["selected_cycle_utc"]
    lat, lon = 42.9017, 140.7589
    series = []
    for variable in ("snowd", "snowc_acc", "snowl_acc"):
        for lead in (0, 3, 6, 12, 24, 48):
            params = {
                "group": "KIMG", "nwp": "NE57", "data": "U", "name": variable,
                "tmfc": cycle, "hf": str(lead), "disp": "A", "help": "1",
                "lat": str(lat), "lon": str(lon),
                "authKey": os.environ.get("KMA_AUTH_KEY", "").strip(),
            }
            item = {"model": "KIMG", "variable": variable,
                    "cycle_utc": cycle, "forecast_hour": lead}
            try:
                response = session.get(KIM_POINT, params=params, timeout=(10, 35))
                body = response.text or ""
                rows = []
                for line in body.splitlines():
                    match = re.match(
                        r"^\s*(\d{10})\s+(\d{10})\s+\d+\s+\d+\s+([-+0-9.eE]+)\s+(.+?)\s*$",
                        line,
                    )
                    if not match or line.lstrip().startswith("#"):
                        continue
                    try:
                        row_cycle, valid_time = match.group(1), match.group(2)
                        value = float(match.group(3))
                    except (ValueError, OverflowError):
                        continue
                    if row_cycle == cycle and abs(value) < 1.0e19:
                        rows.append({"valid_time_utc": valid_time, "value": value,
                                     "name_unit": match.group(4)})
                item.update({
                    "http_status": response.status_code,
                    "rows": rows,
                    "api_errors": [x.strip() for x in body.splitlines()
                                   if re.search(r"#\s*ERROR\s*:", x, re.I)],
                })
            except Exception as exc:
                item["error"] = f"{type(exc).__name__}: {str(exc)[:220]}"
            series.append(item)
            record("kim_lead_series", **item)
            time.sleep(0.35)
    report["kim"]["lead_series"] = series
    report["kim"]["lead_series_status"] = "PROBED"


def probe_nasa(session, report):
    dataset = f"{NASA_BASE}/tavg1_2d_lnd_Nx.latest"
    # This land diagnostic collection declares snodp and snomas in lowercase.
    # PRECSNO is not assumed to exist in this collection; snowfall flux is a separate field search.
    item = {"dataset": dataset, "variables": ["snodp", "snomas"]}
    try:
        das = session.get(dataset + ".das", timeout=(8, 20))
        item["das_http_status"] = das.status_code
        item["das_preview"] = das.text[:5000]
        if das.status_code == 200:
            declared = []
            for var in item["variables"]:
                if re.search(rf"^\s*{var}\s*\{{", das.text, re.M | re.I):
                    declared.append(var)
            item["declared_variables"] = declared
            if declared:
                # Probe the Kutchan/Niseko Hokkaido grid cell.
                lat_idx, lon_idx = 532, 1026
                query = ",".join(
                    f"{var}[0:1:2][{lat_idx}:1:{lat_idx}][{lon_idx}:1:{lon_idx}]"
                    for var in declared
                )
                data = session.get(dataset + ".ascii?" + query, timeout=(10, 35))
                item["data_http_status"] = data.status_code
                item["data_preview"] = data.text[:5000]
                item["data_bytes"] = len(data.content)
    except Exception as exc:
        item["error"] = f"{type(exc).__name__}: {str(exc)[:250]}"
    report["nasa"] = item
    record("nasa", **item)

def main():
    session = requests.Session()
    session.headers.update({"User-Agent": "JejuWeather-Snow-Diagnostic/2.0"})
    report = {
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "stations": [{"name": n, "lat": la, "lon": lo} for n, la, lo in STATIONS],
        "open_meteo": [],
        "nasa": {},
        "kim": {"probes": []},
        "scope": "Read-only Hokkaido snow-positive availability probe plus Jeju control; no production data, model scores, or weights are modified.",
    }
    probe_open_meteo(session, report)
    probe_kim(session, report)
    probe_kimg_snow_leads(session, report)
    probe_nasa(session, report)
    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    OUT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"REPORT_SAVED={OUT}", flush=True)
    print(f"OPEN_METEO_REQUESTS={len(report['open_meteo'])}", flush=True)
    print(f"NASA_DATASET_STATUS={report['nasa'].get('das_http_status', report['nasa'].get('error', 'UNKNOWN'))}", flush=True)
    print(f"KIM_STATUS={report['kim'].get('status', 'UNKNOWN')}", flush=True)
    # This is an availability diagnostic: provider-specific failures are evidence, not CI failures.
    return 0

if __name__ == "__main__":
    sys.exit(main())
