"""基于逐事件折外预测、统计表和实时记录，复算报告中的事件数与阈值指标。"""
from pathlib import Path
import pandas as pd, numpy as np, sys, json
from scipy.stats import spearmanr
from sklearn.metrics import confusion_matrix,precision_recall_fscore_support
root=Path(sys.argv[1])
load=lambda t:pd.read_csv(root/'out'/('ads_'+t+'.csv'))
m=load('model_metrics')
assert len(m)==95 and len(m.drop_duplicates(['model','feature_set','split_type','neg_ratio','fold']))==80
o=pd.read_parquet(root/'oof')
assert o.event_id.is_unique and len(o)==m.query("exp_id=='A' and model=='gbt' and split_type=='spatial' and feature_set=='TS'").n_test.sum()
assert ((7*o.blat2+13*o.blon2)%5==o.fold).all()
print('records',len(o),'blocks',o[['blat2','blon2']].drop_duplicates().shape,'mag missing',o.mag.isna().sum())
for t in [.1,.3,.5,.7,.9]:
 p=o.p_blast.ge(t)
 print('threshold',t,confusion_matrix(o.label,p).ravel(),precision_recall_fscore_support(o.label,p,average='binary',zero_division=0)[:3])
o['pred']=o.p_blast.ge(.5)
pd.crosstab([o.fold,o.label],o.pred).to_csv(root/'confusion.csv')
print(pd.crosstab([o.net,o.label],o.pred))
print('removals',o.pred.sum(),'labels',o.label.sum())
for field,group,mask in [('hour_dist','local_hour',range(8,18)),('dow_dist','local_dow',range(1,6))]:
 df=load(field)
 for typ,y in df.groupby('type_group'):
  k=y.loc[y[group].isin(mask),'cnt'].sum()
  print(field,typ,k,y.cnt.sum(),100*k/y.cnt.sum(),y.loc[y.cnt.idxmax()].to_dict(),y.loc[y.cnt.idxmin()].to_dict())
g=load('daynight_grid')
print('grids',len(g),'null',g.rq_all.isna().sum(),g.rq_eq.isna().sum())
for col in ['rq_all','rq_eq']:
 q=g.dropna(subset=[col])
 print(col,q[col].median(),spearmanr(q.blast_share,q[col]).statistic)
for mask in [g.rq_all.le(1),g.rq_all.ge(2),g.rq_all.ge(3)]:
 q=g[mask]
 print(len(q),q.n_blast.sum(),q.n_eq.sum(),q.blast_share.median(),q.n_blast.sum()/(q.n_blast.sum()+q.n_eq.sum()))
t=load('type_count')
print('explosions',t.query("type_group=='blast'").cnt.sum(),len(t))
print('counts by year',load('year_trend').groupby('yr').cnt.sum().nlargest(3))
print('top3', load('net_blast').n_blast.nlargest(3).sum())
print('net coverage',o.net.value_counts().to_dict())
print('missing years',set(range(2000,2027))-set(load('year_trend').yr))
print('live',pd.read_csv(root/'stream.tsv',sep='\t',header=None)[16].value_counts())
