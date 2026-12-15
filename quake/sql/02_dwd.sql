-- =====================================================================
-- 02_dwd.sql  DWD 明细层：剔脏、去重、标准化、派生时间与空间字段
-- 运行：hive -f 02_dwd.sql
-- 清洗规则
--   R1 行级剔除：事件号或时间缺失
--   R2 行级剔除：经纬度越界
--   R3 行级剔除：时间不在 2000-01-01 至 2026-12-31 之间
--   R4 行级去重：同一 event_id 只保留 updated_utc 最新的一行
--   R5 字段级置空：深度不在 -10 到 800 km 或震级不在 -3 到 10 之间时置为 NULL，保留该行
--   R6 标准化：事件类型、震级类型、台网、状态统一为小写并去空格
-- 派生字段
--   local_ts   地方太阳时秒数 = ts + 经度 * 240（经度每 1 度对应 4 分钟）
--   local_sod  地方太阳时的当日秒数，local_hour 为小时
--   local_dow  星期，0 为周日，6 为周六（1970-01-01 是周四，所以加 4）
--   is_daytime 地方太阳时 08:00 至 17:59 记为白天（共 10 小时）
--   glat1 glon1 为 1 度网格，glat01 glon01 为 0.1 度网格，blat2 blon2 为 2 度空间分块
-- =====================================================================
CREATE TABLE IF NOT EXISTS quake.dwd_quake_event (
  event_id STRING, ts BIGINT, utc_date STRING,
  latitude DOUBLE, longitude DOUBLE, depth DOUBLE, mag DOUBLE, mag_type STRING,
  nst INT, gap DOUBLE, dmin DOUBLE, rms DOUBLE, net STRING,
  horizontal_error DOUBLE, depth_error DOUBLE, mag_error DOUBLE, mag_nst INT,
  status STRING, event_type STRING,
  type_group STRING COMMENT 'earthquake / blast / other',
  is_blast INT COMMENT '1 blast, 0 earthquake, NULL other',
  local_sod INT, local_hour INT, local_dow INT, is_daytime INT, is_weekend INT,
  glat1 INT, glon1 INT, glat01 INT, glon01 INT, blat2 INT, blon2 INT,
  mag_bin DOUBLE COMMENT 'magnitude rounded to 0.1'
)
COMMENT 'DWD cleaned events, one row per event'
PARTITIONED BY (yr INT)
STORED AS ORC;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=1000;
SET hive.exec.max.dynamic.partitions.pernode=1000;

INSERT OVERWRITE TABLE quake.dwd_quake_event PARTITION (yr)
SELECT
  d.event_id, d.ts, d.utc_date, d.latitude, d.longitude,
  IF(d.depth BETWEEN -10 AND 800, d.depth, NULL) AS depth,
  IF(d.mag BETWEEN -3 AND 10, d.mag, NULL) AS mag,
  d.mag_type, d.nst, d.gap, d.dmin, d.rms, d.net,
  d.horizontal_error, d.depth_error, d.mag_error, d.mag_nst,
  d.status, d.event_type, d.type_group,
  CASE d.type_group WHEN 'blast' THEN 1 WHEN 'earthquake' THEN 0 ELSE NULL END AS is_blast,
  d.local_sod,
  CAST(FLOOR(d.local_sod / 3600) AS INT) AS local_hour,
  d.local_dow,
  IF(d.local_sod >= 28800 AND d.local_sod < 64800, 1, 0) AS is_daytime,
  IF(d.local_dow IN (0, 6), 1, 0) AS is_weekend,
  CAST(FLOOR(d.latitude) AS INT) AS glat1,
  CAST(FLOOR(d.longitude) AS INT) AS glon1,
  CAST(FLOOR(d.latitude * 10) AS INT) AS glat01,
  CAST(FLOOR(d.longitude * 10) AS INT) AS glon01,
  CAST(FLOOR(d.latitude / 2) AS INT) AS blat2,
  CAST(FLOOR(d.longitude / 2) AS INT) AS blon2,
  IF(d.mag BETWEEN -3 AND 10, ROUND(d.mag, 1), NULL) AS mag_bin,
  CAST(SUBSTR(d.utc_date, 1, 4) AS INT) AS yr
FROM (
  SELECT c.*,
         CAST(PMOD(c.local_ts, 86400) AS INT) AS local_sod,
         CAST(PMOD(FLOOR(c.local_ts / 86400) + 4, 7) AS INT) AS local_dow
  FROM (
    SELECT b.*,
           b.ts + CAST(ROUND(b.longitude * 240) AS BIGINT) AS local_ts,
           CASE
             WHEN b.event_type = 'earthquake' THEN 'earthquake'
             WHEN b.event_type IN ('quarry blast', 'explosion', 'mining explosion',
                                   'chemical explosion', 'industrial explosion',
                                   'experimental explosion', 'accidental explosion') THEN 'blast'
             ELSE 'other'
           END AS type_group
    FROM (
      SELECT a.*,
             ROW_NUMBER() OVER (PARTITION BY a.event_id ORDER BY a.updated_utc DESC) AS rn
      FROM (
        SELECT event_id, ts, utc_date, latitude, longitude, depth, mag,
               LOWER(TRIM(mag_type)) AS mag_type, nst, gap, dmin, rms,
               LOWER(TRIM(net)) AS net, updated_utc,
               horizontal_error, depth_error, mag_error, mag_nst,
               LOWER(TRIM(status)) AS status,
               LOWER(TRIM(event_type)) AS event_type
        FROM quake.ods_quake_event
        WHERE event_id IS NOT NULL
          AND ts IS NOT NULL
          AND latitude BETWEEN -90 AND 90
          AND longitude BETWEEN -180 AND 180
          AND ts >= 946684800
          AND ts < 1798761600
      ) a
    ) b
    WHERE b.rn = 1
  ) c
) d;

-- 跑完必须验证：分区数、总行数、三类事件各多少
SELECT yr, COUNT(*) AS cnt FROM quake.dwd_quake_event GROUP BY yr ORDER BY yr;
SELECT type_group, COUNT(*) AS cnt FROM quake.dwd_quake_event GROUP BY type_group;
