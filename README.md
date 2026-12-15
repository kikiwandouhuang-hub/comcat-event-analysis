# ComCat 地震目录分析与人工爆破识别

一次采石场爆破会留下与地震相似的目录记录。这个项目用事件时间、深度和定位质量识别已有爆破标签，再检验筛选结果怎样改变各台网的震级频度统计。

**3,489,663 条历史记录 · 323 个月 · 9 个建模台网 · 208 条实时回放记录**

![Kibana 实际运行截图，显示地方时、年度记录、历史爆破网格与实时事件](docs/kibana.png)

上图取自 2026 年 12 月 14 日的本地 Kibana。历史目录覆盖 2000 年 1 月至 2026 年 11 月，右下角展示采集时的近一日事件。历史数据及实时事件均来自 [USGS ComCat](https://earthquake.usgs.gov/data/comcat/)。

## 三个实验发现

| 问题 | 实测结果 |
| --- | --- |
| 按月下载会漏掉事件吗？ | 2018 年年度计数比各月合计多 1。按事件号定位到 10 月 31 日 23:59:59.520 UTC 的 uw61501862。将接口查询延伸到次月零时，再按左闭右开窗口归属事件，重新取得当月全部 12,407 条记录。 |
| 同一地点的历史记录对识别有多大帮助？ | 加入位置特征的梯度提升树在随机五折上的平均 PR-AUC 为 0.9799，在 2° 空间分块五折上为 0.8839。两种切分同时改变了可用的位置历史和测试样本分布。 |
| 识别爆破能改善震级统计吗？ | 固定完整性震级后，ci 台网的 b 值绝对偏差从 0.0149 降至 0.0020，uw 台网则从 0.0242 增至 0.0400。uw 漏检爆破的平均分档震级为 2.084，高于检出组的 1.634。 |

[五折实验结果](results/out/ads_model_summary.csv) · [各台网震级统计](results/out/ads_bvalue.csv) · [月度数据清单](results/monthly_audit.csv)

## 快速复核

在仓库根目录用 Python 3 运行以下命令。测试使用标准库和随仓库提供的真实快照，逐条重算 208 条回放记录的分数，并核对月度计数和空间五折指标。

```bash
python3 -m unittest discover -s tests -v
```

[测试实录](docs/test-results.txt) · [部署与数据库初始化](docs/deploy.md)

## 系统架构

```mermaid
flowchart LR
    U[USGS 历史目录] --> M[分月下载与窗口核验]
    M --> F[Flume 文件通道] --> K[Kafka 历史主题] --> H[HDFS 消费文件]
    M --> D[HDFS 直传文件]
    D --> W[Hive / Spark SQL]
    H --> V[记录数与行摘要核验]
    D --> V
    W --> S[Spark MLlib]
    W --> A[ADS 汇总]
    S --> A
    A --> Q[Sqoop] --> DB[(MySQL)]
    A --> E[(Elasticsearch)]
    R[USGS 近一日源] --> T[Flume / Kafka 实时主题]
    T --> L[轻量逻辑回归] --> E
    E --> B[Kibana 看板]
```

## 数据实体与关联

图中展示逻辑关联。Hive 以事件号连接明细和预测，MySQL 保存分析结果，原始事件和逐条预测留在数仓。

```mermaid
erDiagram
    NETWORK ||--o{ EVENT : reports
    EVENT ||--o| ML_SAMPLE : selected
    ML_SAMPLE ||--|| OOF_PREDICTION : scored_once
    GRID ||--o{ EVENT : contains
    NETWORK ||--o{ B_ESTIMATE : summarized
    EVENT {
      string event_id PK
      string net
      bigint ts
      double mag
    }
    ML_SAMPLE {
      string event_id PK
      int label
    }
    OOF_PREDICTION {
      string event_id PK
      int fold
      double p_blast
    }
    GRID {
      int glat1
      int glon1
    }
    NETWORK {
      string net PK
    }
    B_ESTIMATE {
      string net
      string variant
      double ref_mc
      double b_at_ref_mc
    }
```

## 从事件标签到目录复核

```mermaid
flowchart TD
    A[校验事件号、时间和坐标] --> B{已复核且属于入选台网的地震或爆破？}
    B -->|是| C[按空间块分成五折]
    C --> D[在训练折填补缺失值并抽样]
    D --> E[在留出折计算分数]
    E --> F[比较精确率、召回率和复核量]
    E --> G[构造混合、地震参照、模型筛后三份目录]
    G --> H[固定各台网完整性震级并比较 b 值]
    B -->|其他地震记录| J[用最终模型评分]
    J --> K[按预设 0.9 阈值生成复核名单]
```

历史候选共 719,941 条，最高分为 0.8137，预设高分名单为空。实时模型使用六个特征，随附快照中所有记录的目录类型均为地震。空间泛化指标来自带标签的历史留出折。

[打开已执行的分析 Notebook](analysis.ipynb)
