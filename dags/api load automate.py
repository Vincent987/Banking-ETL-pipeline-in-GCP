from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# 导入工具函数（解耦后的核心逻辑）
from dags.spark_processing_utils import (
    load_api_to_bq_raw,
    process_risk_category,
    process_currency_details,
    process_largest_country,
)

# 1. 默认调度配置（通用配置，无需修改）
default_args = {
    "owner": "airflow",
    "depends_on_past": False,  # 不依赖上一次执行结果
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,  # 失败不发邮件（可根据需求开启）
    "retries": 1,  # 失败重试1次
    "retry_delay": timedelta(minutes=5),  # 重试间隔5分钟
}

# 2. DAG定义（仅负责任务编排）
with DAG(
    dag_id="country_data_pipeline_simplified",  # DAG唯一ID
    default_args=default_args,
    description="简化后的国家数据处理DAG（解耦业务逻辑）",
    schedule_interval=timedelta(days=1),  # 每天执行1次
    catchup=False,  # 不补跑历史任务
    tags=["api", "spark", "bigquery", "simplified"],  # 标签，便于筛选
) as dag:

    # 任务1：加载API数据到BigQuery原始表（前置任务）
    task_load_raw = PythonOperator(
        task_id="load_api_to_bq_raw",
        python_callable=load_api_to_bq_raw,  # 直接调用工具函数
    )

    # 任务2：风险分类处理（依赖任务1）
    task_risk = PythonOperator(
        task_id="process_risk_category", python_callable=process_risk_category
    )

    # 任务3：货币详情提取（依赖任务1）
    task_currency = PythonOperator(
        task_id="process_currency_details", python_callable=process_currency_details
    )

    # 任务4：地区最大人口国家分析（依赖任务1）
    task_largest = PythonOperator(
        task_id="process_largest_country", python_callable=process_largest_country
    )


    # ----------------------
# 1. 定义数据倾斜检测函数（传感器）
# ----------------------
def detect_data_skew(df, threshold_ratio=5.0, sample_ratio=1.0):
    """
    检测DataFrame是否存在数据倾斜
    :param df: 待检测的DataFrame
    :param threshold_ratio: 倾斜阈值（某分区数据量/平均数据量 > 阈值则判定为倾斜）
    :param sample_ratio: 采样比例（全量检测耗时可降低采样率）
    :return: 布尔值（是否倾斜）+ 倾斜详情
    """
    # 获取各分区数据量（可采样优化性能）
    partition_sizes = (
        df.rdd.sample(False, sample_ratio)
        .mapPartitionsWithIndex(lambda idx, iter: [(idx, len(list(iter)))])
        .collect()
    )

    if not partition_sizes:
        return False, "无数据分区"

    # 计算分区大小、平均值
    sizes = [size for idx, size in partition_sizes]
    avg_size = sum(sizes) / len(sizes)
    max_size = max(sizes)
    max_idx = [idx for idx, size in partition_sizes if size == max_size][0]

    # 判断是否倾斜
    if max_size / avg_size > threshold_ratio:
        detail = (
            f"数据倾斜检测到！分区 {max_idx} 数据量 {max_size}，"
            f"平均分区数据量 {avg_size:.1f}，比值 {max_size/avg_size:.1f} > 阈值 {threshold_ratio}"
        )
        return True, detail
    else:
        return (
            False,
            f"无明显倾斜（最大/平均比值 {max_size/avg_size:.1f} ≤ 阈值 {threshold_ratio}）",
        )


# ----------------------
# 2. 定义倾斜时的终止函数
# ----------------------
def terminate_on_skew(spark, message):
    print(f"告警：{message}，终止任务以避免资源占用...")
    spark.stop()  # 终止Spark会话
    sys.exit(1)  # 退出程序


# ----------------------
# 原有函数和初始化逻辑保持不变（bq_full_load、SparkSession创建等）
# ----------------------
def bq_full_load(spark, df, mod, bqdbname, bqtblname): ...  # 保持原有实现


spark = SparkSession.builder.appName("JsonSchemaExample").getOrCreate()
# ----------------------
# 3. 在关键节点插入检测逻辑
# ----------------------
# （1）原始数据加载后检测
urls = [...]  # 原有URL列表
all_data = []
for url in urls:
    ...  # 原有数据获取逻辑
df = spark.createDataFrame(all_data, schema=schema)
# 检测原始数据是否倾斜
is_skewed, msg = detect_data_skew(df, threshold_ratio=5.0)
if is_skewed:
    terminate_on_skew(spark, msg)
else:
    print(f"原始数据检测：{msg}")
# （2）explode操作后检测（易引发倾斜的高危操作）
currency_df = df.select(
    col("name.common").alias("country"),
    explode(col("currencies")).alias("currency_code", "currency_details"),
    ...,  # 原有逻辑
)
# 检测拆分后的货币数据是否倾斜
is_skewed, msg = detect_data_skew(
    currency_df, threshold_ratio=8.0
)  # explode后可提高阈值
if is_skewed:
    terminate_on_skew(spark, msg)

else:
    print(f"货币数据检测：{msg}")
# （3）其他关键步骤（如聚合前）可同理添加检测
...  # 后续处理逻辑（风险分类、人口分析等）


# 3. 任务依赖编排：任务1完成后，并行执行任务2-4

task_load_raw >> [task_risk, task_currency, task_largest]
