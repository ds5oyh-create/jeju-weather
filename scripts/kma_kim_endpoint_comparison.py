#!/usr/bin/env python3
"""Read-only, bounded KIMR/KIML RAIN comparison across KMA endpoints."""
import json, math, os, re, time
from datetime import datetime, timezone, timedelta
from pathlib import Path
import requests

TS = "https://apihub.kma.go.kr/api/typ06/url/nwp_nc_tser_down.php"
STD = "https://apihub.kma.go.kr/api/typ06/cgi-bin/url/nph-kim_nc_pt_txt2_std"
MODELS = [
    {"group":"KIMR","nwp":"R030","distance_limit_km":12.0},
    {"group":"KIML","nwp":"L010","distance_limit_km":5.0},
]
STATIONS = [
    {"name":"제주","lat":33.5141,"lon":126.5297},
    {"name":"고산","lat":33.2938,"lon":126.1628},
    {"name":"성산","lat":33.3868,"lon":126.8802},
    {"name":"서귀포","lat":33.2461,"lon":126.5653},
]
LEADS = [0, 3, 6, 12, 24, 36, 48]

def distance_km(a,b,c,d):
    p1,p2=math.radians(a),math.radians(c)
    dp=math.radians(c-a); dl=math.radians(d-b)
    h=math.sin(dp/2)**2+math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
    return 6371.0088*2*math.asin(min(1,math.sqrt(h)))

def parse_tser(body, cycle):
    rows=[]
    for line in (body or "").splitlines():
        f=line.split()
        if len(f)<6: continue
        try:
            c,lead,valid=f[0],int(f[1]),f[2]
            lon,lat,val=map(float,f[3:6])
        except (ValueError,OverflowError): continue
        if c==cycle and re.fullmatch(r"\d{10}",valid) and lead>=0 and all(math.isfinite(x) for x in (lon,lat,val)) and 0<=val<1e19:
            rows.append({"lead":lead,"valid_utc":valid,"lon":lon,"lat":lat,"value":val})
    return sorted(rows,key=lambda x:x["lead"])

def parse_std(body, cycle):
    rows=[]
    header_grid=None
    for line in (body or "").splitlines():
        m=re.search(r"Lon\s*=\s*([0-9.+-]+),\s*Lat\s*=\s*([0-9.+-]+)",line)
        if m:
            try: header_grid={"lon":float(m.group(1)),"lat":float(m.group(2))}
            except ValueError: pass
        f=line.split()
        if len(f)<6 or not re.fullmatch(r"\d{10}",f[0]): continue
        try:
            c,valid=f[0],f[1]
            varno,level=int(f[2]),int(f[3])
            val=float(f[4])
            name=f[5]
        except (ValueError,OverflowError): continue
        if c==cycle and re.fullmatch(r"\d{10}",valid) and math.isfinite(val) and 0<=val<1e19:
            rows.append({"valid_utc":valid,"varno":varno,"level":level,"value":val,"name":name,"grid":header_grid})
    return rows,header_grid

def main():
    key=os.environ.get("KMA_AUTH_KEY","").strip()
    if not key:
        print("ERROR: KMA_AUTH_KEY missing"); return 2
    now=datetime.now(timezone.utc).replace(minute=0,second=0,microsecond=0)
    cycle=(now.replace(hour=(now.hour//6)*6)-timedelta(hours=6)).strftime("%Y%m%d%H")
    session=requests.Session()
    session.headers["User-Agent"]="JejuWeather-KIM-endpoint-compare/1.0"
    report={"created_utc":now.isoformat(),"cycle_utc":cycle,"leads":LEADS,"models":MODELS,"stations":STATIONS,"results":[]}
    total=0
    for model in MODELS:
      for st in STATIONS:
        base={"model":model["group"],"station":st["name"],"cycle_utc":cycle}
        tsparams={"group":model["group"],"data":"U","vars":"RAIN","hf1":"0","hf2":"48","hf_int":"1","tmfc":cycle,"lon":f'{st["lon"]:.5f}',"lat":f'{st["lat"]:.5f}',"authKey":key}
        item={**base,"timeseries":{},"standardized":{}}
        try:
            t0=time.monotonic()
            r=session.get(TS,params=tsparams,timeout=(8,50)); body=r.text or ""
            parsed=parse_tser(body,cycle)
            within=[x for x in parsed if distance_km(st["lat"],st["lon"],x["lat"],x["lon"])<=model["distance_limit_km"]]
            nearest=min((distance_km(st["lat"],st["lon"],x["lat"],x["lon"]) for x in parsed),default=None)
            item["timeseries"]={"http":r.status_code,"seconds":round(time.monotonic()-t0,2),"bytes":len(body),"parsed_rows":len(parsed),"within_production_radius":len(within),"nearest_grid_km":round(nearest,2) if nearest is not None else None,"values":{str(x["lead"]):{"valid_utc":x["valid_utc"],"value_mm":x["value"],"grid_distance_km":round(distance_km(st["lat"],st["lon"],x["lat"],x["lon"]),2)} for x in within}}
        except requests.RequestException as e:
            item["timeseries"]={"error":type(e).__name__+": "+str(e)[:160]}
        for lead in LEADS:
            params={"group":model["group"],"nwp":model["nwp"],"data":"U","name":"RAIN","tmfc":cycle,"hf":str(lead),"disp":"A","help":"0","lat":f'{st["lat"]:.5f}',"lon":f'{st["lon"]:.5f}',"authKey":key}
            try:
                t0=time.monotonic()
                r=session.get(STD,params=params,timeout=(8,45)); body=r.text or ""
                rows,grid=parse_std(body,cycle)
                # One point request should yield one forecast record for the requested valid time.
                expected=(datetime.strptime(cycle,"%Y%m%d%H")+timedelta(hours=lead)).strftime("%Y%m%d%H")
                matching=[x for x in rows if x["valid_utc"]==expected and "RAIN" in x["name"].upper()]
                item["standardized"][str(lead)]={"http":r.status_code,"seconds":round(time.monotonic()-t0,2),"bytes":len(body),"parsed_rows":len(rows),"matching_rows":len(matching),"grid":grid,"value_mm":matching[0]["value"] if matching else None,"name":matching[0]["name"] if matching else None,"varno":matching[0]["varno"] if matching else None}
            except requests.RequestException as e:
                item["standardized"][str(lead)]={"error":type(e).__name__+": "+str(e)[:160]}
            total+=1
            time.sleep(0.15)
        comparisons=[]
        tsvals=item["timeseries"].get("values",{})
        for lead in LEADS:
            std=item["standardized"].get(str(lead),{})
            ts=tsvals.get(str(lead))
            sv=std.get("value_mm")
            comparisons.append({"lead":lead,"time_series_mm":ts.get("value_mm") if ts else None,"time_series_within_radius":bool(ts),"standardized_mm":sv,"difference_mm":round(ts["value_mm"]-sv,4) if ts and sv is not None else None})
        item["comparison"]=comparisons
        report["results"].append(item)
        print(f'{model["group"]}/{st["name"]}: TS rows={item["timeseries"].get("parsed_rows",0)} within={item["timeseries"].get("within_production_radius",0)} nearest_km={item["timeseries"].get("nearest_grid_km")} STD valid={sum(1 for x in item["standardized"].values() if x.get("value_mm") is not None)}/{len(LEADS)}')
    Path("kim_endpoint_comparison.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    ts_ok=sum(1 for x in report["results"] if x["timeseries"].get("parsed_rows",0)>0)
    std_ok=sum(1 for x in report["results"] if any(y.get("value_mm") is not None for y in x["standardized"].values()))
    print(f"SUMMARY cycle={cycle} station_model_pairs={len(report['results'])} TS_nonempty={ts_ok}/8 STD_nonempty={std_ok}/8 point_requests={total}")
    return 0 if std_ok or ts_ok else 1

if __name__=="__main__": raise SystemExit(main())
