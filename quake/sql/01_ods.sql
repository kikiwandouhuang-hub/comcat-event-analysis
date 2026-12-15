-- =====================================================================
-- 01_ods.sql  ODS 贴源层：外部表直接指向 HDFS 上的原始 TSV，不做任何修改
-- 运行：hive -f 01_ods.sql
-- 列顺序必须与 scripts/01_download_usgs.py 里的 OUT_COLS 完全一致
-- =====================================================================
CREATE DATABASE IF NOT EXISTS quake;

-- 主链路：下载得到的 TSV 直接上传 HDFS
CREATE EXTERNAL TABLE IF NOT EXISTS quake.ods_quake_event (
  event_id          STRING  COMMENT 'USGS event id, unique',
  time_utc          STRING  COMMENT 'origin time, ISO8601 UTC string',
  ts                BIGINT  COMMENT 'origin time, UTC epoch seconds',
  utc_date          STRING  COMMENT 'UTC date yyyy-MM-dd',
  latitude          DOUBLE  COMMENT 'degrees',
  longitude         DOUBLE  COMMENT 'degrees',
  depth             DOUBLE  COMMENT 'km',
  mag               DOUBLE  COMMENT 'magnitude',
  mag_type          STRING  COMMENT 'magnitude type: ml md mb mw ...',
  nst               INT     COMMENT 'number of stations used for location',
  gap               DOUBLE  COMMENT 'largest azimuthal gap, degrees',
  dmin              DOUBLE  COMMENT 'distance to nearest station, degrees',
  rms               DOUBLE  COMMENT 'travel time residual rms, seconds',
  net               STRING  COMMENT 'contributing network code',
  updated_utc       STRING  COMMENT 'last update time',
  place             STRING  COMMENT 'text description of location',
  event_type        STRING  COMMENT 'earthquake, quarry blast, explosion ...',
  horizontal_error  DOUBLE  COMMENT 'km',
  depth_error       DOUBLE  COMMENT 'km',
  mag_error         DOUBLE  COMMENT 'magnitude error',
  mag_nst           INT     COMMENT 'stations used for magnitude',
  status            STRING  COMMENT 'reviewed or automatic',
  location_source   STRING  COMMENT 'network that located the event',
  mag_source        STRING  COMMENT 'network that computed the magnitude'
)
COMMENT 'ODS raw catalog, TSV downloaded from the USGS API'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/quake/ods/quake_event';

-- 验证链路：从 Kafka 消费落盘的同一份数据，结构完全相同，互不干扰
CREATE EXTERNAL TABLE IF NOT EXISTS quake.ods_quake_event_kafka (
  event_id STRING, time_utc STRING, ts BIGINT, utc_date STRING,
  latitude DOUBLE, longitude DOUBLE, depth DOUBLE, mag DOUBLE, mag_type STRING,
  nst INT, gap DOUBLE, dmin DOUBLE, rms DOUBLE, net STRING, updated_utc STRING,
  place STRING, event_type STRING, horizontal_error DOUBLE, depth_error DOUBLE,
  mag_error DOUBLE, mag_nst INT, status STRING, location_source STRING, mag_source STRING
)
COMMENT 'ODS raw catalog, dumped from Kafka'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/quake/ods_kafka/quake_event';

-- 建完立刻验证：行数应等于下载脚本 _manifest.csv 里 rows_written 之和
SELECT COUNT(*) AS ods_rows, COUNT(DISTINCT event_id) AS ods_distinct_id FROM quake.ods_quake_event;
