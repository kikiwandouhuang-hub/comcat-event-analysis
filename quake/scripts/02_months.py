"""按月调度 01_download_usgs，逐月核对数据量，默认 4 个并行任务。"""
import csv, io, time, importlib, sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
usgs = importlib.import_module("01_download_usgs")
out = Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)
def month(ym):
    y,m = ym
    dest = out / ('usgs_%04d%02d.tsv'%ym)
    if dest.exists(): return
    a = usgs.month_start_ms(y,m)
    b = usgs.month_start_ms(y+(m==12), m%12+1)-1
    start = time.time()
    stats = dict(api_count=0, rows=0, requests=0, mismatch=0)
    part = dest.with_suffix('.part')
    with part.open('w',encoding='utf-8') as f:
        usgs.download_window(a,b,{},f,stats,18000,0.35)
    if stats['rows'] != stats['api_count'] or stats['mismatch'] or not stats['rows']:
        raise ValueError((ym,stats))
    part.replace(dest)
    return ['%04d-%02d'%ym,stats['api_count'],stats['rows'],stats['requests'],stats['mismatch'],round(time.time()-start,2)]
mf=out/'_manifest.csv'
with mf.open('a',encoding='utf-8',newline='') as f, ThreadPoolExecutor(4) as pool:
    w=csv.writer(f)
    if not f.tell(): w.writerow('month,api_count,rows_written,requests,mismatch_windows,seconds'.split(','))
    jobs={pool.submit(month,ym):ym for ym in usgs.iter_months((2000,1),(2026,12))}
    errors=[]
    for fut in as_completed(jobs):
        try: row=fut.result()
        except Exception as e:
            errors.append((jobs[fut],str(e)))
            print(errors[-1],flush=True)
            continue
        if row:
            print(row,flush=True)
            w.writerow(row)
            f.flush()
    if errors: raise SystemExit(str(errors))
