"""校验下载的 24 列、月份、条数和 SHA-256。指定第二个文件时按行摘要比较 Kafka 与原始记录（保留重数）。"""
import csv, hashlib, sys
from pathlib import Path
from collections import Counter
root=Path(sys.argv[1])
manifest={r['month']:r for r in csv.DictReader((root/'_manifest.csv').open())}
months=[f'{y:04d}-{m:02d}' for y in range(2000,2027) for m in range(1,13) if (y,m)<(2026,12)]
assert sorted(manifest)==months
rows=[]
digests=[]
annual=Counter()
for month in months:
    path=root/('usgs_'+month.replace('-','')+'.tsv')
    stats=manifest[month]
    sha=hashlib.sha256()
    with path.open('rb') as f:
        for n,line in enumerate(f,1):
            assert line.count(b'\t')==23 and line.split(b'\t',2)[1][:7]==month.encode(),(path,n)
            sha.update(line)
            if len(sys.argv)>2: digests.append(hashlib.sha256(line).digest())
    assert n==int(stats['api_count'])==int(stats['rows_written']) and stats['mismatch_windows']=='0'
    annual[month[:4]]+=n
    rows.append((month,n,sha.hexdigest()))
with open('monthly_audit.csv','w',newline='') as f:
    w=csv.writer(f)
    w.writerow(['month','rows','sha256'])
    w.writerows(rows)
for year,count in sorted(annual.items()): print(year,count)
print('months',len(months),'rows',sum(annual.values()),'columns',24,'mismatch',0,flush=True)
if len(sys.argv)>2:
    with open(sys.argv[2],'rb') as f: other=[hashlib.sha256(line).digest() for line in f]
    print('Kafka messages',len(other),flush=True)
    digests.sort()
    other.sort()
    assert other==digests, 'Kafka and source differ'
    print('SHA-256 multiset match',hashlib.sha256(b''.join(digests)).hexdigest())
