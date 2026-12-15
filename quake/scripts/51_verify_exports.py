"""逐行比较 MySQL 和 CSV，核对索引文档数及空间字段。"""
import csv,json,subprocess,urllib.request as req,sys
from pathlib import Path
from collections import Counter
from decimal import Decimal
from urllib.parse import quote
root=Path(sys.argv[1])
names={'overview':None,'type_count':'type_count','hour_dist':'hour_dist','dow_dist':'dow_dist','daynight_grid':'grid','net_blast':'net_blast','year_trend':'year_trend','model_summary':'model_summary','feature_importance':'feature_importance','bvalue':'bvalue','suspect_blast':'suspect'}
def get(path):
    return json.load(req.urlopen('http://127.0.0.1:19214/'+path))
def normalize(row):
    def cell(x):
        if x in ('NULL',''):return None
        try:return Decimal(x)
        except: return x
    return tuple(map(cell,row))
for name,idx in names.items():
    table='ads_'+name
    rows=list(csv.reader((root/'out'/(table+'.csv')).open()))
    got=subprocess.check_output(['docker','exec','qr-db','sh','-c','MYSQL_PWD="$(cat /run/mysql-pass)" mysql -B -uroot quake -e "select * from '+table+'"'],text=True)
    dst=[x.split('\t') for x in got.splitlines()]
    if not dst:
        cols=subprocess.check_output(['docker','exec','qr-db','sh','-c','MYSQL_PWD="$(cat /run/mysql-pass)" mysql -BN -uroot quake -e "show columns from '+table+'"'],text=True)
        dst=[[line.split('\t')[0] for line in cols.splitlines()]]
    assert rows[0]==dst[0] and Counter(map(normalize,rows[1:]))==Counter(map(normalize,dst[1:])),table
    count=get('quake_'+idx+'/_count')['count'] if idx else None
    assert count is None or count==len(dst)-1
    print(table,len(rows)-1,len(dst)-1,'ES',count)
for idx in ['quake_event','quake_realtime','quake_grid','quake_suspect']:
    assert get(idx+'/_mapping')[idx]['mappings']['properties']['location']['type']=='geo_point'
    print(idx,get(idx+'/_count')['count'],'geo_point')
stream=get('quake_realtime/_search?size=5000')['hits']['hits']
by_id={r.split('\t')[0] for r in (root/'stream.tsv').read_text().splitlines()}
assert by_id=={d['_id'] for d in stream}
with (root/'rt_scores.csv').open('w',newline='') as f:
    w=csv.writer(f)
    w.writerow(['event_id','time','event_type','p_blast','pred_label'])
    for r in sorted(stream,key=lambda row:row['_id']):
        w.writerow([r['_source'][k] for k in ['event_id','time','event_type','p_blast','pred_label']])
print('live max',max(r['_source']['p_blast'] for r in stream),Counter(r['_source']['pred_label'] for r in stream))
