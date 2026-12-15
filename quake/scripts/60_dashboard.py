"""创建 Kibana 7.17 的 Vega 可视化与仪表板，并从服务端导出实际保存对象。"""
import json,sys,urllib.request as req,urllib.error
from pathlib import Path
base='http://127.0.0.1:15614/api/saved_objects'
land=json.load(open(sys.argv[1]))['features']
for d in land: d['properties']={}
def send(path,obj):
    request=req.Request(base+path,data=json.dumps(obj,ensure_ascii=False).encode(),headers={'kbn-xsrf':'true','Content-Type':'application/json'})
    try:return req.urlopen(request,timeout=60).read()
    except urllib.error.HTTPError as e: raise RuntimeError(e.read().decode())
def obj(typ,id,attributes,refs=None):
    result=send('/'+typ+'/'+id+'?overwrite=true',dict(attributes=attributes,references=refs or []))
    info=json.loads(result)
    print(info['type'],info['id'],info['attributes']['title'])
def source(index,body,prop='hits.hits'):
    return {'url':{'index':index,'body':body},'format':{'property':prop}}
def plot(index,xt,field,yt,fieldy,srt,kind='line'):
    s=source(index,{'size':150,'query':{'terms':{'type_group':['earthquake','blast']}}})
    return {'$schema':'https://vega.github.io/schema/vega-lite/v5.json','data':s,
        'transform':[{'calculate':"datum._source.type_group === 'blast' ? '爆破' : '地震'",'as':'类型'},
                     {'calculate':'datum._source.'+field,'as':'x'},{'calculate':'datum._source.'+fieldy,'as':'y'}],
        'mark':{'type':kind,'point':True,'strokeWidth':2.4},
        'encoding':{'x':{'field':'x','type':'ordinal','title':xt,'axis':{'labelAngle':0,'values':srt}},
        'y':{'field':'y','type':'quantitative','title':yt,'scale':{'type':'log'} if fieldy=='cnt' else {'zero':True}},
        'color':{'field':'类型','scale':{'domain':['地震','爆破'],'range':['#145c88','#c85929']},'legend':{'orient':'top','title':None,'direction':'horizontal'}},
        'tooltip':[{'field':'类型'},{'field':'x','title':xt},{'field':'y','title':yt}]},
        'config':{'view':{'stroke':None},'axis':{'gridColor':'#e6ecf0','titleFontSize':13,'labelFontSize':11},'legend':{'labelFontSize':13}}}
def map_spec(live):
    if live:
        src=source('quake_realtime',{'size':5000,'sort':[{'time':'desc'}]})
        paths=['datum._source.location.lon','datum._source.location.lat','datum._source.mag','datum._source.event_id']
    else:
        src=source('quake_event',{'size':0,'query':{'term':{'type_group':'blast'}},'aggs':{'points':{'geohash_grid':{'field':'location','precision':3,'size':10000},'aggs':{'center':{'geo_centroid':{'field':'location'}}}}}},'aggregations.points.buckets')
        paths=['datum.center.location.lon','datum.center.location.lat','datum.doc_count','datum.key']
    return {'$schema':'https://vega.github.io/schema/vega/v5.json','padding':2,
      'projections':[{'name':'world','type':'equirectangular','scale':{'signal':'min(width/6.29, height/3.15)'},'translate':{'signal':'[width/2,height/2]'}}],
      'data':[{'name':'land','values':land},{'name':'pts',**src,'transform':[
      *[{'type':'formula','expr':expr,'as':field} for field,expr in zip(['lon','lat','n','id'],paths)],
      {'type':'geopoint','projection':'world','fields':['lon','lat'],'as':['x','y']}]}],
      'marks':[{'type':'shape','from':{'data':'land'},'transform':[{'type':'geoshape','projection':'world'}],
      'encode':{'update':{'fill':{'value':'#dce5ea'},'stroke':{'value':'#a7bac5'},'strokeWidth':{'value':0.45}}}},
      {'type':'symbol','from':{'data':'pts'},'encode':{'update':{'x':{'field':'x'},'y':{'field':'y'},
      'size':{'signal':'8+max(0,datum.n)*6' if live else '5+2.5*sqrt(datum.n)'},
      'fill':{'value':'#0b658e' if live else '#d35e22'},'opacity':{'value':0.72},'tooltip':{'signal':"{'ID':datum.id,'经度':datum.lon,'纬度':datum.lat,'"+('震级' if live else '事件数')+"':datum.n}"}}}}]}
obj('index-pattern','comcat-qr-event',{'title':'quake_event','fields':'[]'})
panels=[]; refs=[]
for i,(name,title,spec) in enumerate([
 ('solar','地方太阳时分布',plot('quake_hour_dist','地方太阳时（小时）','local_hour','类内占比（%）','pct',list(range(0,24,2)))),
 ('annual','年度目录记录量（2026 年截至 11 月）',plot('quake_year_trend','年份','yr','事件数（对数刻度）','cnt',list(range(2000,2027,3)))),
 ('history','历史爆破记录分布 · 圆点按网格事件数缩放',map_spec(False)),
 ('stream','USGS 近一日快照 · 圆点按震级缩放',map_spec(True))]):
    id='comcat-qr-'+name
    vis={'title':title,'type':'vega','params':{'spec':json.dumps(spec,ensure_ascii=False)},'aggs':[]}
    obj('visualization',id,{'title':title,'visState':json.dumps(vis,ensure_ascii=False),'uiStateJSON':'{}','description':'USGS ComCat / Natural Earth 1:110m','kibanaSavedObjectMeta':{'searchSourceJSON':'{"query":{"query":"","language":"kuery"},"filter":[]}'}})
    ref='panel_'+name
    refs.append(dict(name=ref,id=id,type='visualization'))
    panels.append(dict(type='visualization',panelIndex=str(i+1),panelRefName=ref,version='7.17.28',embeddableConfig={},gridData=dict(x=i%2*24,y=i//2*14,w=24,h=14 if i<2 else 16,i=str(i+1))))
id='comcat-qr-overview'
obj('dashboard',id,{'title':'地震目录与人工爆破监测','description':'USGS ComCat，底图为 Natural Earth 1:110m 陆地轮廓','panelsJSON':json.dumps(panels),'optionsJSON':'{"useMargins":true,"hidePanelTitles":false}','timeRestore':False,'kibanaSavedObjectMeta':{'searchSourceJSON':'{"query":{"query":"","language":"kuery"},"filter":[]}'}},refs)
Path(sys.argv[2]).write_bytes(send('/_export',{'objects':[{'type':'dashboard','id':id},{'type':'index-pattern','id':'comcat-qr-event'}],'includeReferencesDeep':True}))
