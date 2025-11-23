from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# 将项目根目录添加到系统路径（根据实际环境调整）
sys.path.append("/home/safainctech/Unified_Financial_Data_Lake_for_Advanced_Analytics")
from syn_Driver import main as etl_main

# 默认DAG参数
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2023, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# 定义DAG
with DAG(
    "financial_data_ingestion",
    default_args=default_args,
    description="A DAG to perform incremental/full load from RDBMS to BigQuery",
    schedule_interval=timedelta(days=1),  # 每天执行一次
    catchup=False,
    tags=["financial", "ingestion", "bigquery"],
) as dag:

    def run_etl(**context):
        """执行ETL主函数"""
        # 配置文件路径（根据实际环境调整）
        sparksess_path = "/home/safainctech/Unified_Financial_Data_Lake_for_Advanced_Analytics/sparksess.properties"
        dbprop_path = "/home/safainctech/Unified_Financial_Data_Lake_for_Advanced_Analytics/connection.properties"

        # 检查点文件路径（根据实际环境调整）
        checkpoint_accounts = "/home/safainctech/Unified_Financial_Data_Lake_for_Advanced_Analytics/checkpoints/accounts_checkpoint.txt"
        checkpoint_transactions = "/home/safainctech/Unified_Financial_Data_Lake_for_Advanced_Analytics/checkpoints/transactions_checkpoint.txt"
        checkpoint_payments = "/home/safainctech/Unified_Financial_Data_Lake_for_Advanced_Analytics/checkpoints/payments_checkpoint.txt"

        # 创建检查点目录（如果不存在）
        os.makedirs(os.path.dirname(checkpoint_accounts), exist_ok=True)

        # 调用主函数
        etl_main(
            arg1_sparksess=sparksess_path,
            arg2_dbpropfile=dbprop_path,
            arg3_checkpointfile_accounts=checkpoint_accounts,
            arg4_checkpointfile_transactions=checkpoint_transactions,
            arg5_checkpointfile_payments=checkpoint_payments,
        )

    # 定义ETL任务
    etl_task = PythonOperator(
        task_id="financial_data_etl", python_callable=run_etl, provide_context=True
    )

    # 任务执行顺序（此处只有一个任务）
    etl_task
