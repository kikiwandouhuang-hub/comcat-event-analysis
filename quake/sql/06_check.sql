-- =====================================================================
-- 06_check.sql  数据质量勾稽：把每一层的行数和每条清洗规则剔除的行数对起来
-- 运行：hive -f 06_check.sql   把输出截图放进报告，作为数据可信的证据
-- 应当成立的等式
--   ods_rows = r1_missing_key + r2_bad_coord + r3_bad_time + passed_rows
--   passed_rows - passed_distinct_id = 被 R4 去掉的重复行数
--   passed_distinct_id = DWD 总行数
-- =====================================================================
SELECT COUNT(*) AS ods_rows,
       SUM(t.r1) AS r1_missing_key,
       SUM(t.r2) AS r2_bad_coord,
       SUM(t.r3) AS r3_bad_time,
       SUM(t.ok) AS passed_rows,
       COUNT(DISTINCT IF(t.ok = 1, t.event_id, NULL)) AS passed_distinct_id
FROM (
  SELECT event_id,
         IF(event_id IS NULL OR ts IS NULL, 1, 0) AS r1,
         IF(event_id IS NOT NULL AND ts IS NOT NULL
            AND IF(latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180, 0, 1) = 1, 1, 0) AS r2,
         IF(event_id IS NOT NULL AND ts IS NOT NULL
            AND latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180
            AND IF(ts >= 946684800 AND ts < 1798761600, 0, 1) = 1, 1, 0) AS r3,
         IF(event_id IS NOT NULL AND ts IS NOT NULL
            AND latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180
            AND ts >= 946684800 AND ts < 1798761600, 1, 0) AS ok
  FROM quake.ods_quake_event
) t;

SELECT COUNT(*) AS dwd_rows, COUNT(DISTINCT event_id) AS dwd_distinct_id FROM quake.dwd_quake_event;

-- 字段级置空（R5）影响了多少个值
SELECT SUM(IF(depth IS NOT NULL AND IF(depth BETWEEN -10 AND 800, 0, 1) = 1, 1, 0)) AS r5_depth_nullified,
       SUM(IF(mag IS NOT NULL AND IF(mag BETWEEN -3 AND 10, 0, 1) = 1, 1, 0))       AS r5_mag_nullified
FROM quake.ods_quake_event;

-- Kafka 验证链路：行数可以比文件链路多（至少一次投递），去重后的事件数必须相同
SELECT 'file'  AS src, COUNT(*) AS n_rows, COUNT(DISTINCT event_id) AS distinct_id FROM quake.ods_quake_event
UNION ALL
SELECT 'kafka' AS src, COUNT(*) AS n_rows, COUNT(DISTINCT event_id) AS distinct_id FROM quake.ods_quake_event_kafka;
