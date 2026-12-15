-- =====================================================================
-- 05_ml_sample.sql  建模样本表：一行一个事件，特征只用目录信息
-- 运行：hive -f 05_ml_sample.sql
-- 样本筛选的三个条件
--   1 只要天然地震和爆破两类，其他类型不参与
--   2 只要有标注爆破习惯的台网，因为不标注的台网会把爆破也记成地震，标签不可信
--   3 只要人工复核过的事件，因为自动定位的事件默认记为地震，标签同样不可信
-- 特征分三组
--   T 时间：hour_sin hour_cos is_daytime is_weekend
--   S 震源与定位质量：depth mag nst gap dmin rms horizontal_error depth_error mag_nst mt_ml mt_md mt_mc
--   L 位置：latitude longitude，以及建模脚本里按训练集计算的 cell_blast_rate
-- =====================================================================
DROP TABLE IF EXISTS quake.ml_event_sample;
CREATE TABLE quake.ml_event_sample STORED AS ORC AS
SELECT e.event_id, e.ts, e.yr, e.net,
       e.latitude, e.longitude, e.glat01, e.glon01, e.blat2, e.blon2,
       e.is_blast AS label,
       SIN(2 * PI() * e.local_sod / 86400) AS hour_sin,
       COS(2 * PI() * e.local_sod / 86400) AS hour_cos,
       CAST(e.is_daytime AS DOUBLE) AS is_daytime,
       CAST(e.is_weekend AS DOUBLE) AS is_weekend,
       e.local_hour, e.local_dow,
       e.depth, e.mag,
       CAST(e.nst AS DOUBLE) AS nst, e.gap, e.dmin, e.rms,
       e.horizontal_error, e.depth_error,
       CAST(e.mag_nst AS DOUBLE) AS mag_nst,
       CAST(IF(e.mag_type = 'ml', 1, 0) AS DOUBLE)          AS mt_ml,
       CAST(IF(e.mag_type = 'md', 1, 0) AS DOUBLE)          AS mt_md,
       CAST(IF(e.mag_type IN ('mc', 'mh'), 1, 0) AS DOUBLE) AS mt_mc
FROM quake.dwd_quake_event e
JOIN quake.ads_net_blast n ON e.net = n.net
WHERE n.labels_blast = 1
  AND e.is_blast IS NOT NULL
  AND e.status = 'reviewed';

-- 验证：样本量、正样本数、正样本占比
SELECT COUNT(*) AS n_sample, SUM(label) AS n_blast, ROUND(AVG(label), 6) AS blast_rate
FROM quake.ml_event_sample;
SELECT net, COUNT(*) AS n, SUM(label) AS n_blast FROM quake.ml_event_sample GROUP BY net ORDER BY n DESC;
