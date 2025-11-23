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

    # 3. 任务依赖编排：任务1完成后，并行执行任务2-4
    task_load_raw >> [task_risk, task_currency, task_largest]
