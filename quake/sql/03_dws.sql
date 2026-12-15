-- =====================================================================
-- 03_dws.sql  DWS 汇总层：按主题轻度汇总，明细只在这里被扫一遍
-- 运行：hive -f 03_dws.sql
--   时间主题  dws_time_profile   事件类别 x 星期 x 小时
--   空间主题  dws_grid_1deg      1 度网格
--   台网主题  dws_net_summary    每个台网一行
--   震级主题  dws_mag_freq       台网 x 事件类别 x 震级档
--   年度主题  dws_year_type      年份 x 事件类型
-- =====================================================================

-- 时间主题：最多 3 x 7 x 24 = 504 行
DROP TABLE IF EXISTS quake.dws_time_profile;
CREATE TABLE quake.dws_time_profile STORED AS ORC AS
SELECT type_group, local_dow, local_hour, COUNT(*) AS cnt
FROM quake.dwd_quake_event
GROUP BY type_group, local_dow, local_hour;

-- 空间主题：每个 1 度网格一行，白天与夜间分别计数，供昼夜比使用
DROP TABLE IF EXISTS quake.dws_grid_1deg;
CREATE TABLE quake.dws_grid_1deg STORED AS ORC AS
SELECT glat1, glon1,
       COUNT(*)                                                  AS n_all,
       SUM(IF(type_group = 'earthquake', 1, 0))                  AS n_eq,
       SUM(IF(type_group = 'blast', 1, 0))                       AS n_blast,
       SUM(IF(type_group = 'other', 1, 0))                       AS n_other,
       SUM(IF(type_group <> 'other' AND is_daytime = 1, 1, 0))   AS n_day,
       SUM(IF(type_group <> 'other' AND is_daytime = 0, 1, 0))   AS n_night,
       SUM(IF(type_group = 'earthquake' AND is_daytime = 1, 1, 0)) AS n_eq_day,
       SUM(IF(type_group = 'earthquake' AND is_daytime = 0, 1, 0)) AS n_eq_night,
       AVG(mag) AS avg_mag, MAX(mag) AS max_mag, AVG(depth) AS avg_depth
FROM quake.dwd_quake_event
GROUP BY glat1, glon1;

-- 台网主题：每个台网的事件构成，用来判断哪些台网有标注爆破的习惯
DROP TABLE IF EXISTS quake.dws_net_summary;
CREATE TABLE quake.dws_net_summary STORED AS ORC AS
SELECT net,
       COUNT(*)                                  AS n_all,
       SUM(IF(type_group = 'earthquake', 1, 0))  AS n_eq,
       SUM(IF(type_group = 'blast', 1, 0))       AS n_blast,
       SUM(IF(type_group = 'other', 1, 0))       AS n_other,
       SUM(IF(status = 'reviewed', 1, 0))        AS n_reviewed,
       MIN(yr) AS first_yr, MAX(yr) AS last_yr,
       AVG(mag) AS avg_mag
FROM quake.dwd_quake_event
GROUP BY net;

-- 震级主题：频度-震级分布的原料，估计 b 值时不用再回扫明细
DROP TABLE IF EXISTS quake.dws_mag_freq;
CREATE TABLE quake.dws_mag_freq STORED AS ORC AS
SELECT net, type_group, mag_bin, COUNT(*) AS cnt
FROM quake.dwd_quake_event
WHERE mag_bin IS NOT NULL
GROUP BY net, type_group, mag_bin;

-- 年度主题：保留原始事件类型，事件类型构成和年度趋势都从这里出
DROP TABLE IF EXISTS quake.dws_year_type;
CREATE TABLE quake.dws_year_type STORED AS ORC AS
SELECT yr, event_type, type_group, COUNT(*) AS cnt
FROM quake.dwd_quake_event
GROUP BY yr, event_type, type_group;

-- 行数级联验证：每张汇总表的计数之和都应等于 DWD 总行数（震级主题等于震级非空的行数）
SELECT 'dwd_total' AS item, COUNT(*) AS v FROM quake.dwd_quake_event
UNION ALL SELECT 'dws_time_profile_sum', SUM(cnt) FROM quake.dws_time_profile
UNION ALL SELECT 'dws_grid_1deg_sum', SUM(n_all) FROM quake.dws_grid_1deg
UNION ALL SELECT 'dws_net_summary_sum', SUM(n_all) FROM quake.dws_net_summary
UNION ALL SELECT 'dws_year_type_sum', SUM(cnt) FROM quake.dws_year_type
UNION ALL SELECT 'dwd_mag_not_null', COUNT(mag_bin) FROM quake.dwd_quake_event
UNION ALL SELECT 'dws_mag_freq_sum', SUM(cnt) FROM quake.dws_mag_freq;
