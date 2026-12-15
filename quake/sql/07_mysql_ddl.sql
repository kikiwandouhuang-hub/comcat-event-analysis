-- =====================================================================
-- 07_mysql_ddl.sql  MySQL 结果库：表结构与 Hive 的 ADS 表逐列对应
-- 运行：mysql -h mysql -uroot -p < 07_mysql_ddl.sql
-- Sqoop export 按列的位置对应，所以这里的列顺序不能改
-- =====================================================================
CREATE DATABASE IF NOT EXISTS quake DEFAULT CHARACTER SET utf8mb4;
USE quake;

DROP TABLE IF EXISTS ads_overview;
CREATE TABLE ads_overview (
  n_all BIGINT, n_eq BIGINT, n_blast BIGINT, n_other BIGINT, first_yr INT, last_yr INT
);

DROP TABLE IF EXISTS ads_type_count;
CREATE TABLE ads_type_count (
  event_type VARCHAR(64), type_group VARCHAR(16), cnt BIGINT, pct DOUBLE
);

DROP TABLE IF EXISTS ads_hour_dist;
CREATE TABLE ads_hour_dist (
  type_group VARCHAR(16), local_hour INT, cnt BIGINT, pct DOUBLE
);

DROP TABLE IF EXISTS ads_dow_dist;
CREATE TABLE ads_dow_dist (
  type_group VARCHAR(16), local_dow INT, cnt BIGINT, pct DOUBLE
);

DROP TABLE IF EXISTS ads_daynight_grid;
CREATE TABLE ads_daynight_grid (
  glat1 INT, glon1 INT, center_lat DOUBLE, center_lon DOUBLE,
  n_all BIGINT, n_eq BIGINT, n_blast BIGINT, n_day BIGINT, n_night BIGINT,
  rq_all DOUBLE, rq_eq DOUBLE, blast_share DOUBLE
);

DROP TABLE IF EXISTS ads_net_blast;
CREATE TABLE ads_net_blast (
  net VARCHAR(16), n_all BIGINT, n_eq BIGINT, n_blast BIGINT, n_other BIGINT, n_reviewed BIGINT,
  blast_share DOUBLE, labels_blast INT, first_yr INT, last_yr INT
);

DROP TABLE IF EXISTS ads_year_trend;
CREATE TABLE ads_year_trend (
  yr INT, type_group VARCHAR(16), cnt BIGINT
);

DROP TABLE IF EXISTS ads_model_summary;
CREATE TABLE ads_model_summary (
  exp_id VARCHAR(8), model VARCHAR(8), feature_set VARCHAR(8), split_type VARCHAR(16),
  neg_ratio INT, n_folds BIGINT,
  auc_roc_mean DOUBLE, auc_roc_std DOUBLE, auc_pr_mean DOUBLE, auc_pr_std DOUBLE,
  precision_mean DOUBLE, recall_mean DOUBLE, f1_mean DOUBLE, train_seconds_mean DOUBLE
);

DROP TABLE IF EXISTS ads_feature_importance;
CREATE TABLE ads_feature_importance (
  model VARCHAR(8), kind VARCHAR(32), feature VARCHAR(32), importance DOUBLE, rk INT
);

DROP TABLE IF EXISTS ads_bvalue;
CREATE TABLE ads_bvalue (
  net VARCHAR(16), variant VARCHAR(16), n_events BIGINT, mc DOUBLE, n_above_mc BIGINT,
  b_value DOUBLE, b_sigma DOUBLE, a_value DOUBLE,
  ref_mc DOUBLE, n_above_ref_mc BIGINT, b_at_ref_mc DOUBLE, b_sigma_at_ref_mc DOUBLE
);

DROP TABLE IF EXISTS ads_suspect_blast;
CREATE TABLE ads_suspect_blast (
  event_id VARCHAR(32), ts BIGINT, `utc_date` VARCHAR(10), latitude DOUBLE, longitude DOUBLE,
  depth DOUBLE, mag DOUBLE, net VARCHAR(16), status VARCHAR(16), local_hour INT, p_blast DOUBLE,
  PRIMARY KEY (event_id)
);
