# 统一配置管理，避免硬编码
GCS_TEMP_BUCKET = "usecases-471314-common-bucket-1/tmp"  # GCS临时桶
API_URLS = [  # 要抓取的API地址
    "https://restcountries.com/v3.1/currency/usd",
    "https://restcountries.com/v3.1/currency/eur",
    "https://restcountries.com/v3.1/currency/sgd",
    "https://restcountries.com/v3.1/currency/inr",
    "https://restcountries.com/v3.1/currency/cad",
]
BQ_TABLES = {  # BigQuery表名映射
    "raw": "bank_raw.api_raw",
    "risk": "bank_analytics.risk_category",
    "currency": "bank_curated.currency_details",
    "largest_country": "bank_analytics.largest_country_details",
}
SPARK_CONFIG = {  # Spark资源配置（根据集群调整）
    "appName": "CountryDataProcessing",
    "jars": "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.29.0",  # BigQuery依赖
    "executor_cores": 2,
    "executor_memory": "4g",
}
