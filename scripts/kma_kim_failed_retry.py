#!/usr/bin/env python3
"""Retry only the 12 failed KIM variable/station pairs from full run 47375211296."""
import csv, json, math, os, re, threading, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
import requests

ENDPOINT = "https://apihub.kma.go.kr/api/typ06/url/nwp_nc_tser_down.php"
TMFC = os.getenv("REQUESTED_TMFC", "2026120406")
KEY = os.environ["KMA_AUTH_KEY"].strip()
STATIONS = {
  184: {"name":"제주","lat":33.5141,"lon":126.5297},
  185: {"name":"고산","lat":33.2938,"lon":126.1628},
  188: {"name":"성산","lat":33.3868,"lon":126.8802},
  189: {"name":"서귀포","lat":33.2461,"lon":126.5653},
}
MODELS = {
 "KIMR": {"data":"U","hf2":"24","hf_int":"1","limit":12.0,
          "vars":{"T2":"T2","U10":"U10","V10":"V10","RH2":"RH2","RAIN":"RAIN"}},
 "KIMG": {"data":"U","hf2":"48","hf_int":"3","limit":15.0,
          "vars":{"t2m":"t2m","u10m":"u10m","v10m":"v10m","rh2m":"rh2m","prec_acc":"prec_acc"}},
}
# Precisely the failed pairs in run 47375211296; successful 48 are not requested again.
FAILED = [
 ("KIMR",184,"RAIN"), ("KIMR",189,"V10"), ("KIMR",189,"RAIN"),
 ("KIMG",184,"t2m"), ("KIMG",184,"u10m"), ("KIMG",184,"v10m"), ("KIMG",184,"rh2m"),
 ("KIMG",185,"t2m"), ("KIMG",185,"u10m"), ("KIMG",185,"v10m"), ("KIMG",185,"rh2m"),
 ("KIMG",188,"t2m"),
]
def haversine(a,b,c,d):
 r=6371; p1,p2=math.radians(a),math.radians(c); dp=math.radians(c-a); dl=math.radians(d-b)
 z=math.sin(dp/2)**2+math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
 return 2*r*math.atan2(math.sqrt(z),math.sqrt(1-z))
def parse(body):
 out=[]
 for line in body.splitlines():
  f=line.split()
  if len(f)<6: continue
  try:
   cycle,lead,valid=f[0],int(f[1]),f[2]; lon,lat,val=map(float,f[3:6])
  except (ValueError,OverflowError): continue
  if re.fullmatch(r"\d{10}",cycle) and re.fullmatch(r"\d{10}",valid) and lead>=0 and all(map(math.isfinite,[lon,lat,val])) and abs(val)<1e19:
   out.append((cycle,lead,lon,lat,val))
 return out
def run(item):
 group, stn, var=item; model=MODELS[group]; station=STATIONS[stn]
 params={"group":group,"data":"U","vars":var,"hf1":"0","hf2":model["hf2"],"hf_int":model["hf_int"],
         "tmfc":TMFC,"lon":f'{station["lon"]:.5f}',"lat":f'{station["lat"]:.5f}',"authKey":KEY}
 attempts=[]; start=time.monotonic(); status="REQUEST_ERROR"; distance=None; rows=0; value=None; error=None
 with requests.Session() as s:
  s.headers["User-Agent"]="JejuWeather-KIM-Failed-Only-Retry/1.0"
  for n in range(1,3):
   t=time.monotonic()
   try:
    resp=s.get(ENDPOINT,params=params,timeout=(8,25))
    parsed=[x for x in parse(resp.text or "") if x[0]==TMFC]
    if resp.status_code==200 and parsed:
     _,_,lon,lat,value=parsed[0]; distance=haversine(station["lat"],station["lon"],lat,lon); rows=len(parsed)
     status="PASS" if distance<=model["limit"] else "GRID_CHECK"
     attempts.append({"attempt":n,"http_status":resp.status_code,"elapsed_seconds":round(time.monotonic()-t,2)})
     break
    status="NO_VALID_ROWS"; error=f"HTTP {resp.status_code}; valid cycle rows={len(parsed)}"
    attempts.append({"attempt":n,"http_status":resp.status_code,"elapsed_seconds":round(time.monotonic()-t,2),"status":status})
    if n==2: break
   except requests.RequestException as e:
    error=f"{type(e).__name__}: {str(e)[:200]}"
    attempts.append({"attempt":n,"error":type(e).__name__,"elapsed_seconds":round(time.monotonic()-t,2)})
    status="TIMEOUT" if isinstance(e,requests.Timeout) else "REQUEST_ERROR"
   if n<2: time.sleep(2)
 return {"run_id":47375211296,"tmfc_utc":TMFC,"group":group,"station":station["name"],"station_id":stn,
         "variable":var,"status":status,"elapsed_seconds":round(time.monotonic()-start,2),
         "attempts":attempts,"valid_rows":rows,"grid_distance_km":round(distance,2) if distance is not None else None,
         "first_value":value,"error":error}
def main():
 if not KEY: raise SystemExit("KMA_AUTH_KEY missing")
 # Historical baseline: 48 passed and these 12 failed in the previous full matrix.
 history=[{"run_id":47375211296,"tmfc_utc":TMFC,"group":g,"station_id":s,"variable":v,
           "status":"FAILED_READ_TIMEOUT","elapsed_seconds":None,"attempts":[],"valid_rows":0,
           "grid_distance_km":None,"first_value":None,"error":"Previous full-matrix run: READ_TIMEOUT"}
          for g,s,v in FAILED]
 results=[]
 print(f"Retrying only {len(FAILED)} previously failed pairs; max_workers=3; max 2 attempts; timeout 8/25s.",flush=True)
 with ThreadPoolExecutor(max_workers=3) as pool:
  futures={pool.submit(run,x):x for x in FAILED}
  for future in as_completed(futures):
   r=future.result(); results.append(r)
   print(json.dumps(r,ensure_ascii=False),flush=True)
 results.sort(key=lambda x:(x["group"],x["station_id"],x["variable"]))
 history.extend(results)
 report={"schema_version":1,"created_at_utc":datetime.now(timezone.utc).isoformat(),
         "baseline_run_id":47375211296,"baseline_full_matrix":{"passed":48,"failed":12,"total":60},
         "retry_run":{"tmfc_utc":TMFC,"requested":len(FAILED),
          "passed":sum(x["status"]=="PASS" for x in results),
          "failed":sum(x["status"]!="PASS" for x in results)},
         "history":history,"retry_results":results}
 Path("kim_failed_retry_metrics.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
 with open("kim_failed_retry_metrics.csv","w",newline="",encoding="utf-8-sig") as f:
  w=csv.DictWriter(f,fieldnames=["run_id","tmfc_utc","group","station","station_id","variable","status","elapsed_seconds","valid_rows","grid_distance_km","first_value","error"])
  w.writeheader()
  for x in history: w.writerow({k:x.get(k) for k in w.fieldnames})
 print("SUMMARY "+json.dumps(report["retry_run"],ensure_ascii=False),flush=True)
 return 0 if report["retry_run"]["failed"]==0 else 1
if __name__=="__main__": raise SystemExit(main())
