-- =====================================================================
-- 04_ads.sql  ADS 应用层：每个分析问题一张结果表，全部从 DWS 出数
-- 运行：hive -f 04_ads.sql
-- ADS 统一用制表符分隔的文本格式，方便 Sqoop 直接导出到 MySQL
-- 所有比例类字段都显式转成 DOUBLE，避免不同引擎把小数字面量当成 DECIMAL 造成类型不一致
-- =====================================================================

-- 结果 0 总览：一行，给看板顶部的指标卡和行数勾稽用
DROP TABLE IF EXISTS quake.ads_overview;
CREATE TABLE quake.ads_overview
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE AS
SELECT SUM(cnt)                                   AS n_all,
       SUM(IF(type_group = 'earthquake', cnt, 0)) AS n_eq,
       SUM(IF(type_group = 'blast', cnt, 0))      AS n_blast,
       SUM(IF(type_group = 'other', cnt, 0))      AS n_other,
       MIN(yr) AS first_yr, MAX(yr) AS last_yr
FROM quake.dws_year_type;

-- 结果 1 事件类型构成
DROP TABLE IF EXISTS quake.ads_type_count;
CREATE TABLE quake.ads_type_count
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE AS
SELECT t.event_type, t.type_group, t.cnt,
       CAST(ROUND(t.cnt * 100.0 / t.total, 4) AS DOUBLE) AS pct
FROM (
  SELECT s.event_type, s.type_group, s.cnt, SUM(s.cnt) OVER () AS total
  FROM (
    SELECT event_type, type_group, SUM(cnt) AS cnt
    FROM quake.dws_year_type
    GROUP BY event_type, type_group
  ) s
) t
ORDER BY t.cnt DESC;

-- 结果 2 地方时 24 小时分布：pct 是该小时占本类事件的百分比
DROP TABLE IF EXISTS quake.ads_hour_dist;
CREATE TABLE quake.ads_hour_dist
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE AS
SELECT t.type_group, t.local_hour, t.cnt,
       CAST(ROUND(t.cnt * 100.0 / t.grp_total, 4) AS DOUBLE) AS pct
FROM (
  SELECT s.type_group, s.local_hour, s.cnt,
         SUM(s.cnt) OVER (PARTITION BY s.type_group) AS grp_total
  FROM (
    SELECT type_group, local_hour, SUM(cnt) AS cnt
    FROM quake.dws_time_profile
    GROUP BY type_group, local_hour
  ) s
) t;

-- 结果 3 星期分布：local_dow 0 为周日，6 为周六
DROP TABLE IF EXISTS quake.ads_dow_dist;
CREATE TABLE quake.ads_dow_dist
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE AS
SELECT t.type_group, t.local_dow, t.cnt,
       CAST(ROUND(t.cnt * 100.0 / t.grp_total, 4) AS DOUBLE) AS pct
FROM (
  SELECT s.type_group, s.local_dow, s.cnt,
         SUM(s.cnt) OVER (PARTITION BY s.type_group) AS grp_total
  FROM (
    SELECT type_group, local_dow, SUM(cnt) AS cnt
    FROM quake.dws_time_profile
    GROUP BY type_group, local_dow
  ) s
) t;

-- 结果 4 昼夜比空间分布
--   Rq = (Nd * Ln) / (Nn * Ld)，白天 Ld = 10 小时，夜间 Ln = 14 小时，所以系数是 1.4
--   rq_all 用地震加爆破计算，rq_eq 只用标为地震的事件计算
--   天然地震不分昼夜，Rq 应接近 1，明显大于 1 说明该网格混有白天集中的人工事件
DROP TABLE IF EXISTS quake.ads_daynight_grid;
CREATE TABLE quake.ads_daynight_grid
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE AS
SELECT glat1, glon1,
       CAST(glat1 + 0.5 AS DOUBLE) AS center_lat, CAST(glon1 + 0.5 AS DOUBLE) AS center_lon,
       n_all, n_eq, n_blast, n_day, n_night,
       CAST(ROUND(IF(n_night > 0, 1.4 * n_day / n_night, NULL), 4) AS DOUBLE)          AS rq_all,
       CAST(ROUND(IF(n_eq_night > 0, 1.4 * n_eq_day / n_eq_night, NULL), 4) AS DOUBLE) AS rq_eq,
       CAST(ROUND(n_blast / (n_eq + n_blast), 4) AS DOUBLE)                            AS blast_share
FROM quake.dws_grid_1deg
WHERE n_eq + n_blast >= 50;

-- 结果 5 各台网的爆破标注情况：labels_blast 等于 1 的台网才进入建模样本
DROP TABLE IF EXISTS quake.ads_net_blast;
CREATE TABLE quake.ads_net_blast
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE AS
SELECT net, n_all, n_eq, n_blast, n_other, n_reviewed,
       CAST(ROUND(n_blast / n_all, 6) AS DOUBLE) AS blast_share,
       IF(n_blast >= 200, 1, 0)     AS labels_blast,
       first_yr, last_yr
FROM quake.dws_net_summary
ORDER BY n_blast DESC;

-- 结果 6 年度趋势
DROP TABLE IF EXISTS quake.ads_year_trend;
CREATE TABLE quake.ads_year_trend
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE AS
SELECT yr, type_group, SUM(cnt) AS cnt
FROM quake.dws_year_type
GROUP BY yr, type_group;

SELECT * FROM quake.ads_overview;
SELECT * FROM quake.ads_net_blast LIMIT 20;
