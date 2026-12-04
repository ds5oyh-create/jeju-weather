#!/usr/bin/env python3
"""Read-only scan for recent observed Jeju ASOS rain events."""
import argparse, json, math, os, sys, time
from datetime import datetime, timedelta, timezone
from pathlib import Path
import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ01/url/kma_sfctm3.php"
STATIONS = [{"name":"제주","stn":184},{"name":"고산","stn":185},{"name":"성산","stn":188},{"name":"서귀포","stn":189}]

def chunks(start, end, days):
    cursor=start
    while cursor<end:
        nxt=min(cursor+timedelta(days=days),end)
        yield cursor,nxt
        cursor=nxt

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--lookback-days",type=int,default=45)
    p.add_argument("--chunk-days",type=int,default=3)
    p.add_argument("--output",default="kim_precip_reports/asos_rain_events.json")
    a=p.parse_args()
    if not 1<=a.lookback_days<=120 or not 1<=a.chunk_days<=7:
        raise SystemExit("lookback-days must be 1..120 and chunk-days 1..7")
    key=os.environ.get("KMA_AUTH_KEY","").strip()
    if not key:
        print("ERROR: KMA_AUTH_KEY secret is missing.")
        return 2
    now=datetime.now(timezone.utc).replace(minute=0,second=0,microsecond=0)
    start=now-timedelta(days=a.lookback_days)
    kst=timezone(timedelta(hours=9))
    found=[]; errors=[]
    session=requests.Session()
    session.headers.update({"User-Agent":"JejuWeather-ASOS-Rain-Event-Scan/1.0"})
    print(f"ASOS RAIN EVENT SCAN: {start.isoformat()} .. {now.isoformat()}")
    for st in STATIONS:
        for begin,finish in chunks(start,now,a.chunk_days):
            params={"tm1":begin.astimezone(kst).strftime("%Y%m%d%H%M"),
                    "tm2":finish.astimezone(kst).strftime("%Y%m%d%H%M"),
                    "stn":str(st["stn"]),"help":"1","disp":"0","authKey":key}
            try:
                r=session.get(ENDPOINT,params=params,timeout=(10,45)); r.raise_for_status()
            except requests.RequestException as e:
                msg=f"{st['stn']} {params['tm1']}..{params['tm2']}: {type(e).__name__}: {str(e)[:160]}"
                errors.append(msg); print("REQUEST_ERROR "+msg); continue
            for line in (r.text or "").splitlines():
                line=line.strip()
                if not line or line.startswith("#"): continue
                f=line.split()
                if len(f)<=44 or len(f[0])!=12 or not f[0].isdigit() or f[1]!=str(st["stn"]): continue
                try:
                    stamp=datetime.strptime(f[0],"%Y%m%d%H%M").replace(tzinfo=kst)
                    rn=float(f[15]); ir=int(float(f[44]))
                except (ValueError,IndexError,OverflowError): continue
                if ir not in (1,4) or not math.isfinite(rn) or not 0.1<=rn<1.0e19: continue
                valid=stamp.astimezone(timezone.utc)
                target=valid-timedelta(hours=24)
                cycle=target.replace(hour=(target.hour//6)*6,minute=0,second=0,microsecond=0)
                found.append({"station":st["name"],"station_id":st["stn"],
                    "observed_time_kst":stamp.strftime("%Y%m%d%H%M"),
                    "valid_time_utc":valid.strftime("%Y%m%d%H"),"rn_mm":round(rn,3),"ir":ir,
                    "interval_hours":3 if stamp.month in (11,12,1,2,3) else 1,
                    "candidate_issue_cycle_utc":cycle.strftime("%Y%m%d%H"),
                    "candidate_lead_hour":int((valid-cycle).total_seconds()//3600)})
            time.sleep(0.12)
    unique={(x["station_id"],x["observed_time_kst"]):x for x in found}
    found=sorted(unique.values(),key=lambda x:(x["valid_time_utc"],x["station_id"]))
    grouped={}
    for x in found:
        e=grouped.setdefault(x["candidate_issue_cycle_utc"],{"cycle_utc":x["candidate_issue_cycle_utc"],"rain_records":0,"observed_rain_sum_mm":0.0,"stations":set()})
        e["rain_records"]+=1; e["observed_rain_sum_mm"]+=x["rn_mm"]; e["stations"].add(x["station"])
    candidates=[{**v,"observed_rain_sum_mm":round(v["observed_rain_sum_mm"],3),"stations":sorted(v["stations"])} for v in grouped.values()]
    candidates.sort(key=lambda x:(-x["observed_rain_sum_mm"],x["cycle_utc"]))
    report={"lookback_days":a.lookback_days,"start_utc":start.isoformat(),"end_utc":now.isoformat(),
        "stations":STATIONS,"rain_observation_count":len(found),"rain_observations":found,
        "candidate_issue_cycles_ranked":candidates,"request_errors":errors,
        "interpretation":"ASOS positive-RN event discovery only; does not certify KIM precipitation accumulation semantics."}
    out=Path(a.output); out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    print(f"RAIN_OBSERVATIONS={len(found)}")
    for x in candidates[:20]: print("RAIN_CYCLE_CANDIDATE "+json.dumps(x,ensure_ascii=False))
    print(f"REPORT: {out}")
    if errors and not found: print("RESULT: FAILED — ASOS requests failed and no rain observations were collected."); return 1
    print("RESULT: PASS — ASOS rain-event scan completed.")
    return 0

if __name__=="__main__": sys.exit(main())
