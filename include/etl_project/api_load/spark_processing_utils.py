from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    BooleanType,
    ArrayType,
    FloatType,
    MapType,
)
from pyspark.sql.functions import col, when, explode, rank
from pyspark.sql.window import Window
import requests
from include.etl_project.api_load.config import (
    GCS_TEMP_BUCKET,
    API_URLS,
    BQ_TABLES,
    SPARK_CONFIG,
)


def create_spark_session():
    """创建并返回SparkSession（抽离重复的Spark初始化逻辑）"""
    spark_builder = SparkSession.builder.appName(SPARK_CONFIG["appName"])
    # 添加BigQuery依赖
    spark_builder.config("spark.jars.packages", SPARK_CONFIG["jars"])
    # 添加资源配置（可选，根据集群调整）
    spark_builder.config("spark.executor.cores", SPARK_CONFIG["executor_cores"])
    spark_builder.config("spark.executor.memory", SPARK_CONFIG["executor_memory"])
    return spark_builder.getOrCreate()


def get_api_schema():
    """定义API返回数据的Schema（抽离重复的Schema定义）"""
    return StructType(
        [
            StructField(
                "name",
                StructType(
                    [
                        StructField("common", StringType(), True),
                        StructField("official", StringType(), True),
                        StructField(
                            "nativeName",
                            MapType(
                                StringType(),
                                StructType(
                                    [
                                        StructField("official", StringType(), True),
                                        StructField("common", StringType(), True),
                                    ]
                                ),
                            ),
                            True,
                        ),
                    ]
                ),
                True,
            ),
            StructField("tld", ArrayType(StringType()), True),
            StructField("cca2", StringType(), True),
            StructField("ccn3", StringType(), True),
            StructField("cca3", StringType(), True),
            StructField("cioc", StringType(), True),
            StructField("independent", BooleanType(), True),
            StructField("status", StringType(), True),
            StructField("unMember", BooleanType(), True),
            StructField(
                "currencies",
                MapType(
                    StringType(),
                    StructType(
                        [
                            StructField("name", StringType(), True),
                            StructField("symbol", StringType(), True),
                        ]
                    ),
                ),
                True,
            ),
            StructField(
                "idd",
                StructType(
                    [
                        StructField("root", StringType(), True),
                        StructField("suffixes", ArrayType(StringType()), True),
                    ]
                ),
                True,
            ),
            StructField("capital", ArrayType(StringType()), True),
            StructField("altSpellings", ArrayType(StringType()), True),
            StructField("region", StringType(), True),
            StructField("subregion", StringType(), True),
            StructField("languages", MapType(StringType(), StringType()), True),
            StructField(
                "translations",
                MapType(
                    StringType(),
                    StructType(
                        [
                            StructField("official", StringType(), True),
                            StructField("common", StringType(), True),
                        ]
                    ),
                ),
                True,
            ),
            StructField("latlng", ArrayType(FloatType()), True),
            StructField("landlocked", BooleanType(), True),
            StructField("borders", ArrayType(StringType()), True),
            StructField("area", FloatType(), True),
            StructField(
                "demonyms",
                MapType(
                    StringType(),
                    StructType(
                        [
                            StructField("f", StringType(), True),
                            StructField("m", StringType(), True),
                        ]
                    ),
                ),
                True,
            ),
            StructField("flag", StringType(), True),
            StructField(
                "maps",
                StructType(
                    [
                        StructField("googleMaps", StringType(), True),
                        StructField("openStreetMaps", StringType(), True),
                    ]
                ),
                True,
            ),
            StructField("population", IntegerType(), True),
            StructField("gini", MapType(StringType(), FloatType()), True),
            StructField("fifa", StringType(), True),
            StructField(
                "car",
                StructType(
                    [
                        StructField("signs", ArrayType(StringType()), True),
                        StructField("side", StringType(), True),
                    ]
                ),
                True,
            ),
            StructField("timezones", ArrayType(StringType()), True),
            StructField("continents", ArrayType(StringType()), True),
            StructField(
                "flags",
                StructType(
                    [
                        StructField("png", StringType(), True),
                        StructField("svg", StringType(), True),
                        StructField("alt", StringType(), True),
                    ]
                ),
                True,
            ),
            StructField(
                "coatOfArms",
                StructType(
                    [
                        StructField("png", StringType(), True),
                        StructField("svg", StringType(), True),
                    ]
                ),
                True,
            ),
            StructField("startOfWeek", StringType(), True),
            StructField(
                "capitalInfo",
                StructType([StructField("latlng", ArrayType(FloatType()), True)]),
                True,
            ),
        ]
    )


def load_api_to_bq_raw():
    """任务1：从API抓取数据，写入BigQuery原始表"""
    spark = create_spark_session()
    try:
        # 1. 抓取API数据
        all_data = []
        for url in API_URLS:
            response = requests.get(url, timeout=10)  # 增加超时，避免卡死
            response.raise_for_status()  # 抛出HTTP错误（如404、500）
            all_data.extend(response.json())

        # 2. 创建DataFrame（使用预定义Schema）
        df = spark.createDataFrame(all_data, schema=get_api_schema())

        # 3. 写入BigQuery原始表
        df.write.mode("overwrite").format("com.google.cloud.spark.bigquery").option(
            "temporaryGcsBucket", GCS_TEMP_BUCKET
        ).option("table", BQ_TABLES["raw"]).save()
        print(f"✅ 原始数据成功写入：{BQ_TABLES['raw']}")
    except Exception as e:
        print(f"❌ 加载API数据失败：{str(e)}")
        raise  # 抛出异常，让Airflow标记任务失败
    finally:
        spark.stop()  # 确保SparkSession关闭，释放资源


def process_risk_category():
    """任务2：风险分类处理（依赖原始表）"""
    spark = create_spark_session()
    try:
        # 1. 读取原始表数据
        df = (
            spark.read.format("com.google.cloud.spark.bigquery")
            .option("table", BQ_TABLES["raw"])
            .load()
        )

        # 2. 风险分类逻辑（核心业务逻辑）
        df_with_risk = df.withColumn(
            "risk_level",
            when((col("region") == "Africa") | (col("population") < 1000000), "High")
            .when((col("region") == "Europe") & (col("population") > 50000000), "Low")
            .otherwise("Medium"),
        ).select(
            col("name.common").alias("country"), "region", "population", "risk_level"
        )

        # 3. 写入风险分类表
        df_with_risk.write.mode("overwrite").format(
            "com.google.cloud.spark.bigquery"
        ).option("temporaryGcsBucket", GCS_TEMP_BUCKET).option(
            "table", BQ_TABLES["risk"]
        ).save()
        print(f"✅ 风险分类数据成功写入：{BQ_TABLES['risk']}")
    except Exception as e:
        print(f"❌ 风险分类处理失败：{str(e)}")
        raise
    finally:
        spark.stop()


def process_currency_details():
    """任务3：货币详情提取（依赖原始表）"""
    spark = create_spark_session()
    try:
        # 1. 读取原始表数据
        df = (
            spark.read.format("com.google.cloud.spark.bigquery")
            .option("table", BQ_TABLES["raw"])
            .load()
        )

        # 2. 货币详情提取逻辑
        currency_df = df.select(
            col("name.common").alias("country"),
            explode(col("currencies")).alias("currency_code", "currency_details"),
            "region",
        ).select(
            "country",
            "currency_code",
            col("currency_details.name").alias("currency_name"),
            col("currency_details.symbol").alias("currency_symbol"),
            "region",
        )

        # 3. 写入货币详情表
        currency_df.write.mode("overwrite").format(
            "com.google.cloud.spark.bigquery"
        ).option("temporaryGcsBucket", GCS_TEMP_BUCKET).option(
            "table", BQ_TABLES["currency"]
        ).save()
        print(f"✅ 货币详情数据成功写入：{BQ_TABLES['currency']}")
    except Exception as e:
        print(f"❌ 货币详情处理失败：{str(e)}")
        raise
    finally:
        spark.stop()


def process_largest_country():
    """任务4：地区最大人口国家分析（依赖原始表）"""
    spark = create_spark_session()
    try:
        # 1. 读取原始表数据
        df = (
            spark.read.format("com.google.cloud.spark.bigquery")
            .option("table", BQ_TABLES["raw"])
            .load()
        )

        # 2. 窗口函数分析逻辑
        window_spec = Window.partitionBy("region").orderBy(col("population").desc())
        largest_country_df = (
            df.withColumn("rank", rank().over(window_spec))
            .filter(col("rank") == 1)
            .select("region", col("name.common").alias("largest_country"), "population")
        )

        # 3. 写入分析表
        largest_country_df.write.mode("overwrite").format(
            "com.google.cloud.spark.bigquery"
        ).option("temporaryGcsBucket", GCS_TEMP_BUCKET).option(
            "table", BQ_TABLES["largest_country"]
        ).save()
        print(f"✅ 地区最大人口国家数据成功写入：{BQ_TABLES['largest_country']}")
    except Exception as e:
        print(f"❌ 地区最大人口国家分析失败：{str(e)}")
        raise
    finally:
        spark.stop()
