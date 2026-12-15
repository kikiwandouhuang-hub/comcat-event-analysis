# 部署与数据库初始化

历史实验使用 Docker、Hadoop 3.5.0、Kafka 4.1.2、Flume 1.11.0、Hive 4.0.0、Spark 3.5.9（Python 3.10.12、Java 17）、MySQL 8.0、Sqoop 1.4.7，以及 Elasticsearch 和 Kibana 7.17.28。主机需有 Bash、Docker、Python 3、pip、curl 和 shasum，并能取得 USGS 数据、镜像和 Apache 安装包。实验环境为 Apple Silicon，Docker 内存约 8 GiB。

## 获取输入并运行

在仓库根目录执行。setup 建立专用 qr1214 网络与单节点 HDFS，已有同名资源时退出。每一阶段成功后再运行下一步。

```bash
python3 quake/scripts/02_months.py input
bash quake/run/project.sh setup
bash quake/run/project.sh land
bash quake/run/project.sh warehouse
bash quake/run/project.sh fit
```

land 核验本次下载的完整性。USGS 会修订历史事件，重新下载的快照可能与随仓库发布的月度摘要有差异。warehouse 在 Hive 和 Spark SQL 中分别执行 01 至 06 号 SQL。fit 生成逐折预测、最终模型和实时评分参数。

## 初始化 MySQL 并导出

在 Bash 中输入数据库密码，或由部署系统注入同名环境变量。export 启动专用 MySQL，使用初始化 SQL 创建 quake 库并重建 11 张 ADS 表，然后通过 Sqoop 写入。这个初始化过程面向新建的专用实例。Sqoop 导出会清空对应结果表。凭据通过受限文件交给容器，工作区 private 目录由 Git 忽略。

```bash
read -rs -p 'MySQL password: ' MYSQL_ROOT_PASSWORD
export MYSQL_ROOT_PASSWORD
bash quake/run/project.sh export
unset MYSQL_ROOT_PASSWORD
bash quake/run/project.sh replay
```

[MySQL 建表 SQL](../quake/sql/07_mysql_ddl.sql) · [导出程序](../quake/scripts/50_sqoop_export.sh)

replay 将仓库内的 USGS 实录写入实时主题，核对事件编号和索引文档数，并建立看板。历史实验验证了这些组件及数据流，当前展示版已运行离线测试，完整容器部署仍需在新环境复测。

[本机看板](http://127.0.0.1:15614/app/dashboards#/view/comcat-qr-overview) · [实录数据](../results/stream.tsv) · [底图来源 Natural Earth](https://www.naturalearthdata.com/downloads/110m-physical-vectors/110m-land/)
