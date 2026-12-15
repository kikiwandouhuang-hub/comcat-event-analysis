"""从正式 ADS 与折外明细生成论文图，用法为 python 42_report.py 结果目录 图片目录。"""
from pathlib import Path
import sys,json
import numpy as np
import pandas as pd
import matplotlib as mpl
mpl.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
from matplotlib import patches as mp
from sklearn.metrics import precision_recall_fscore_support
root=Path(sys.argv[1]); out=Path(sys.argv[2]); out.mkdir(exist_ok=True,parents=True)
def read(name):return pd.read_csv(root/'out'/('ads_'+name+'.csv'))
font=next((s for s in ['SimSun','Songti SC','Noto Serif CJK SC','Source Han Serif SC','STSong','SimHei'] if s in {f.name for f in fm.fontManager.ttflist}),'DejaVu Sans')
print(font)
mpl.rcParams.update({'font.family':['STIXGeneral',font], 'mathtext.fontset':'stix','pdf.fonttype':42,'axes.unicode_minus':False,'font.size':10.5,'axes.spines.top':False,'axes.spines.right':False,'axes.spines.left':False,'axes.edgecolor':'#acb6bb','axes.linewidth':.55,'ytick.major.size':0,'xtick.major.size':2.5,'axes.axisbelow':True,'grid.color':'#d7dfe3','grid.linewidth':.5,'legend.frameon':False,'legend.fontsize':10,'axes.labelpad':3})
navy='#145578';rust='#b24721'; green='#157967'; charcoal='#253743'
def pair(size=(7.1,2.8),ratio=(1,1)):
 f,ax=plt.subplots(1,2,figsize=size,gridspec_kw={'width_ratios':ratio},layout='constrained')
 for a in ax:a.grid(axis='y')
 return f,ax
def save(f,name):
 f.savefig(out/(name+'.pdf'),bbox_inches='tight',pad_inches=.04)
 plt.close(f)
def lab(ax,txt):ax.set_title(txt,loc='left',fontsize=11,pad=8)
f,(a,b)=pair((7.25,2.95),(1.23,1))
h=read('hour_dist');d=read('dow_dist')
for i,(key,c,l) in enumerate([('earthquake',navy,'地震'),('blast',rust,'爆破')]):
 r=h[h.type_group==key].sort_values('local_hour')
 a.plot(r.local_hour+.5,r.pct,'o-',ms=3,lw=1.4,color=c,label=l)
 q=d[d.type_group==key].set_index('local_dow').loc[[1,2,3,4,5,6,0]]
 b.bar(np.arange(7)+(i-.5)*.38,q.pct,.37,color=c)
a.axvspan(8,18,color='#f5ead7',zorder=-1)
a.set(ylim=(0,21),xlim=(0,24),xticks=range(0,25,4),xlabel='地方平太阳时（小时）',ylabel='类内占比（%）')
b.set(ylim=(0,21),xticks=range(7),xticklabels=list('一二三四五六日'),xlabel='星期')
for x in (a,b):x.set_yticks(range(0,21,5))
a.legend(loc='upper left',handlelength=1.4)
lab(a,'（a）小时分布');lab(b,'（b）星期分布')
save(f,'time')
g=read('daynight_grid')
f,(a,b)=pair((7.35,2.85),(1.55,1))
for row in json.load(open(root/'land.geojson'))['features']:
 for ring in row['geometry']['coordinates'][:1]:
  a.add_patch(mp.Polygon(np.asarray(ring),color='#e4e9eb',lw=.3))
a.grid(False)
a.scatter(g.center_lon,g.center_lat,c=np.log2(g.rq_all).clip(-1,1),s=5,cmap='RdBu_r',vmin=-1,vmax=1,lw=0)
a.set(xticks=[-150,-75,0,75,150],yticks=[-60,-30,0,30,60],xlim=(-180,180),ylim=(-72,84),xlabel='经度（°）',ylabel='纬度（°）')
lab(a,'（a）昼夜比（蓝低红高）')
v=g.groupby(pd.cut(g.rq_all,[0,1,1.5,2,3,np.inf],right=False),observed=True).agg({'n_blast':'sum','n_eq':'sum'})
x=100*v.n_blast/(v.n_blast+v.n_eq)
b.bar(range(5),x,color=[navy,navy,rust,rust,rust],width=.62)
for i,y in enumerate(x):b.text(i,y+2,'%.1f'%y,ha='center',fontsize=9.5)
b.set(ylim=(0,89),yticks=[0,20,40,60,80],xticks=range(5),xticklabels=list('ABCDE'),xlabel='昼夜比分组')
lab(b,'（b）组内爆破占比（%）');save(f,'grid')
r=read('model_summary'); z=r[r.exp_id=='A'].set_index(['model','feature_set','split_type'])
f,axs=pair((7.15,2.8))
for ax,fs,t in zip(axs,['TS','TSL'],['（a）时间、震源与定位质量','（b）增加位置特征']):
 for i,(s,c,l) in enumerate([('random',navy,'随机切分'),('spatial',rust,'空间分块')]):
  sub=z.loc[[(m,fs,s) for m in ('lr','rf','gbt')]]
  ax.errorbar(np.arange(3)+(i-.5)*.14,sub.auc_pr_mean,yerr=sub.auc_pr_std,fmt=['o','s'][i],capsize=3,color=c,ms=5,lw=1.3,label=l)
 ax.set(xticks=range(3),xticklabels=['LR','RF','GBT'],xlim=(-.45,2.45),ylim=(0,1.06),yticks=np.arange(0,1.01,.2))
 lab(ax,t)
axs[0].set_ylabel('PR-AUC')
axs[0].legend(loc='lower right');save(f,'split')
q=pd.read_parquet(root/'oof')
f,(a,b)=pair((7.18,2.95))
thr=[.1,.3,.5,.7,.9]; y=q.label.to_numpy()
metrics=np.array([precision_recall_fscore_support(y,q.p_blast.to_numpy()>=t,average='binary',zero_division=0)[:3] for t in thr])
for i,(label,c) in enumerate([('精确率',navy),('召回率',rust),('$F_1$',green)]):
 a.plot(thr,metrics[:,i],['o-','s-','^-'][i],lw=1.3,ms=4,label=label,color=c)
a.legend(loc='lower left',handlelength=1.3);a.set(xticks=thr,xlabel='校正后分数阈值',ylim=(-.04,1.06))
lab(a,'（a）合并五折的阈值表现')
v=q[q.label==1].assign(hit=lambda x:x.p_blast>=.5).groupby('net').hit.mean().sort_values()
b.barh(range(len(v)),v.values,color=navy,height=.58)
b.grid(False); b.set(yticks=range(len(v)),yticklabels=v.index,xticks=[0,.5,1],xlim=(0,1.25),xlabel='召回率')
for i,h in enumerate(v):b.text(h+.027,i,'%.3f'%h,va='center',fontsize=9)
lab(b,'（b）各台网召回率（阈值 0.5）')
save(f,'threshold')
bv=read('bvalue');f,(a,b)=pair((7.2,2.9))
v=bv.pivot(index='net',columns='variant',values='b_at_ref_mc').loc[['ak','us','ci','nc','nn','uw']]
for i,(k,c,label) in enumerate([('contaminated',navy,'混合目录'),('model_clean',rust,'模型筛后')]):
 a.bar(np.arange(len(v))+(i-.5)*.36,v[k]-v.labeled_eq,width=.34,label=label,color=c)
a.axhline(0,lw=.65,c=charcoal);a.set(xticks=range(len(v)),xticklabels=v.index,ylim=(-.045,.024),ylabel='相对标签参照的 b 值差')
a.legend(loc='lower left');lab(a,'（a）固定各台网参照门槛')
u=q[(q.net=='uw')&q.mag.notna()].copy()
u['mbin']=np.floor(u.mag*10+.5)/10
u=u[u.mbin>=1.1]
freq=u[u.label==1].groupby([u.p_blast>=.5,'mbin']).size().unstack(0,fill_value=0).sort_index()
for flag,c,l in [(True,navy,'检出'),(False,rust,'漏检')]:
 b.plot(freq.index,freq[flag],color=c,lw=1.4,label=l)
b.legend(loc='upper right');b.set(xlim=(1.05,3.55),xlabel='震级',ylabel='爆破标签数')
lab(b,'（b）uw 台网分档计数');save(f,'bvalue')
print(u.groupby(['label',u.p_blast>=.5]).mbin.agg(['size','mean']))
