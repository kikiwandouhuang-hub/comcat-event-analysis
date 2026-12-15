"""验证逐事件折外覆盖与误差，复核候选分数并保存用于独立复算的最小明细。"""
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
import importlib, json, sys, os
sys.path.insert(0,os.path.dirname(os.path.realpath(__file__)))
features = importlib.import_module('22_ml_final').features_from_dwd
spark=SparkSession.builder.appName('comcat_validate').enableHiveSupport().getOrCreate()
spark.sparkContext.setLogLevel('WARN')
s=spark.table('quake.ml_event_sample')
p=spark.table('quake.ml_oof_prediction')
n=s.count()
pos=s.filter('label=1').count()
beta=5*pos/(n-pos)
assert p.count()==n and p.select('event_id').distinct().count()==n
test=s.join(p.withColumnRenamed('label','y'),'event_id')
assert test.count()==n and not test.where('label<>y or fold<>pmod(7*blat2+13*blon2,5) or p_blast is null').count()
test.select('event_id','fold','label','net','mag','p_blast','blat2','blon2').write.mode('overwrite').parquet('file:///stage/oof')
test.groupBy('fold','label',(F.col('p_blast')>=0.5).alias('pred')).count().orderBy('fold','label','pred').show(25)
d=spark.table('quake.dwd_quake_event')
cand=d.filter("type_group='earthquake'").join(s.select('event_id'),'event_id','left_anti')
model=PipelineModel.load('/quake/model/blast_gbt_ts')
a=model.transform(features(cand)).select(vector_to_array('probability')[1].alias('p'))
v=a.select((beta*a.p/(beta*a.p+1-a.p)).alias('q')).cache()
res=v.selectExpr("count(*) as candidates","max(q) as maximum","sum(if(q>=0.5,1,0)) as ge05","sum(if(q>=0.9,1,0)) as ge09","percentile_approx(q, array(0.5,0.9,0.99,0.999),100000) as percentiles").first().asDict()
res.update(n=n,pos=pos,beta=beta,oof=n)
print(res)
with open('/stage/diagnostics.json','w') as out: json.dump(res,out,indent=2)
spark.stop()
