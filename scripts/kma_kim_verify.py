#!/usr/bin/env python3
"""Verify archived KIM forecasts against hourly KMA ASOS observations."""
import csv, json, math, os
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import requests

ROOT=Path("jeju_weather_data")
KIM_DIR=ROOT/"kim_forecasts"
WEIGHTS_FILE=ROOT/"jeju_cumulative_weights_v8.json"
OUT_JSON=KIM_DIR/"kim_verification_latest.json"
OUT_CSV=KIM_DIR/"kim_verification_summary.csv"
ASOS_URL="https://apihub.kma.go.kr/api/typ01/url/kma_sfctm3.php"
STATIONS={"184":"제주","185":"고산","188":"성산","189":"서귀포"}
MODELS=("KIMR","KIMG","KIML")
KST=timezone(timedelta(hours=9))

def safe_float(v):
    try:
        x=float(v)
        return x if math.isfinite(x) else None
    except (TypeError,ValueError):
        return None

def metrics(rows):
    if not rows: return {"n":0,"mae_c":None,"rmse_c":None,"bias_c":None}
    errors=[x["forecast_c"]-x["observed_c"] for x in rows]
    return {"n":len(errors),"mae_c":round(sum(abs(e) for e in errors)/len(errors),3),
            "rmse_c":round(math.sqrt(sum(e*e for e in errors)/len(errors)),3),
            "bias_c":round(sum(errors)/len(errors),3)}

def fetch_asos_day(session,key,sid,day):
    end=day+timedelta(days=1)
    params={"tm1":day.strftime("%Y%m%d")+"0000","tm2":end.strftime("%Y%m%d")+"0000",
            "stn":sid,"help":"0","authKey":key}
    response=session.get(ASOS_URL,params=params,timeout=(8,25))
    response.raise_for_status()
    found={}
    for line in (response.text or "").splitlines():
        line=line.strip()
        if not line or line.startswith("#"): continue
        p=line.replace(","," ").split()
        if len(p)<=11 or not p[0].isdigit() or len(p[0])!=12 or p[1]!=str(sid): continue
        temp=safe_float(p[11])
        if temp is None or not -45.0<temp<50.0: continue
        try: stamp=datetime.strptime(p[0],"%Y%m%d%H%M")
        except ValueError: continue
        if stamp.minute==0: found[stamp.strftime("%Y-%m-%d %H:%M")]=temp
    return found

def main():
    now=datetime.now(KST).replace(tzinfo=None)
    history_obs=defaultdict(dict)
    if WEIGHTS_FILE.exists():
        try: history=json.loads(WEIGHTS_FILE.read_text(encoding="utf-8"))
        except (OSError,json.JSONDecodeError): history={}
        for sid,name in STATIONS.items():
            for records in history.get(name,{}).get("hourly_history",{}).values():
                for rec in records:
                    stamp=rec.get("time"); temp=safe_float(rec.get("obs_temp"))
                    if stamp and temp is not None: history_obs[sid][stamp]=temp

    archives=sorted(KIM_DIR.glob("kim_temperature_????????.json"))
    payloads=[]; needed=defaultdict(set)
    for fp in archives:
        try: payload=json.loads(fp.read_text(encoding="utf-8"))
        except (OSError,json.JSONDecodeError): continue
        issue=payload.get("issue_time_utc")
        if not issue: continue
        payloads.append((issue,payload))
        for model in MODELS:
            for sid,entry in payload.get("models",{}).get(model,{}).items():
                if sid not in STATIONS: continue
                for row in entry.get("rows",[]):
                    try:
                        valid=datetime.strptime(row.get("valid_time_utc"),"%Y%m%d%H").replace(tzinfo=timezone.utc).astimezone(KST).replace(tzinfo=None)
                    except (TypeError,ValueError): continue
                    if valid<=now: needed[sid].add(valid.date())

    direct=defaultdict(dict); fetch_errors=[]
    key=os.environ.get("KMA_AUTH_KEY","").strip()
    if key:
        session=requests.Session()
        for sid in STATIONS:
            for day in sorted(needed[sid]):
                try: direct[sid].update(fetch_asos_day(session,key,sid,day))
                except requests.RequestException as exc:
                    fetch_errors.append({"station_id":int(sid),"date":day.isoformat(),"error":type(exc).__name__})

    obs=defaultdict(dict)
    for sid in STATIONS:
        obs[sid].update(history_obs[sid]); obs[sid].update(direct[sid])
    paired=defaultdict(list)
    skipped={"future_valid_time":0,"missing_observation":0,"invalid_forecast":0}
    for issue,payload in payloads:
        for model in MODELS:
            for sid,entry in payload.get("models",{}).get(model,{}).items():
                if sid not in STATIONS: continue
                for row in entry.get("rows",[]):
                    forecast=safe_float(row.get("temperature_c")); vt=row.get("valid_time_utc")
                    try:
                        valid=datetime.strptime(vt,"%Y%m%d%H").replace(tzinfo=timezone.utc).astimezone(KST).replace(tzinfo=None)
                        lead=int(row.get("lead_hour"))
                    except (TypeError,ValueError):
                        skipped["invalid_forecast"]+=1; continue
                    if forecast is None:
                        skipped["invalid_forecast"]+=1; continue
                    if valid>now:
                        skipped["future_valid_time"]+=1; continue
                    stamp=valid.strftime("%Y-%m-%d %H:%M"); actual=obs[sid].get(stamp)
                    if actual is None:
                        skipped["missing_observation"]+=1; continue
                    item={"forecast_c":forecast,"observed_c":actual,"lead_hour":lead,"issue_time_utc":issue,"valid_time_kst":stamp}
                    paired[(model,sid,"all")].append(item)
                    band="lead_00_06h" if lead<=6 else ("lead_07_24h" if lead<=24 else "lead_25_48h")
                    paired[(model,sid,band)].append(item)

    summaries=[]
    for model in MODELS:
        for sid,name in STATIONS.items():
            for band in ("all","lead_00_06h","lead_07_24h","lead_25_48h"):
                rows=paired[(model,sid,band)]
                summaries.append({"model":model,"station_id":int(sid),"station":name,"lead_band":band,**metrics(rows)})
    total=sum(len(paired[(m,sid,"all")]) for m in MODELS for sid in STATIONS)
    report={"schema_version":2,"generated_at_kst":datetime.now(KST).isoformat(timespec="seconds"),
      "observation_source":"KMA ASOS hourly API (kma_sfctm3.php), with app snapshot fallback",
      "matching":"exact KST hourly valid-time join; UTC forecast valid time converted to KST; future valid times excluded",
      "units":"degC","archive_files_scanned":len(payloads),"matched_pairs_total":total,
      "minimum_pairs_for_interpretation":48,"observation_days_requested":sum(len(v) for v in needed.values()),
      "direct_observation_records":sum(len(v) for v in direct.values()),"observation_fetch_errors":fetch_errors,
      "skipped":skipped,"ensemble_changed":False,
      "status":"insufficient_samples" if total<48 else "evaluated","summaries":summaries,
      "note":"Read-only verification. Do not promote KIM into ensemble weights from this report alone."}
    KIM_DIR.mkdir(parents=True,exist_ok=True)
    OUT_JSON.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    with OUT_CSV.open("w",newline="",encoding="utf-8-sig") as f:
        fields=["model","station_id","station","lead_band","n","mae_c","rmse_c","bias_c"]
        writer=csv.DictWriter(f,fieldnames=fields); writer.writeheader(); writer.writerows(summaries)
    print(f"KIM VERIFY: {report['status']} | matched={total} | direct ASOS rows={report['direct_observation_records']} | ASOS fetch errors={len(fetch_errors)}")
    print(f"Saved: {OUT_JSON}"); print(f"Saved: {OUT_CSV}")
    return 0

if __name__=="__main__": raise SystemExit(main())
