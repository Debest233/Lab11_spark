import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_timestamp, count, window

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# Podpinamy pobranego wcześniej Hadoopa (folder 'hadoop' jest już w projekcie)
hadoop_home = os.path.join(os.getcwd(), "hadoop")
os.environ["HADOOP_HOME"] = hadoop_home
os.environ["PATH"] += os.pathsep + os.path.join(hadoop_home, "bin")

spark = SparkSession.builder.appName("LAB11_Windows").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

# Wczytanie danych z folderu
df = spark.readStream.schema(schema).option("header", True).csv("data/input_stream")
df = df.withColumn("event_time", to_timestamp(col("event_time")))

df_watermarked = df.withWatermark("event_time", "10 minutes")

sliding_window = df_watermarked \
    .groupBy(window(col("event_time"), "10 minutes", "5 minutes"), col("category")) \
    .agg(count("*").alias("liczba_zdarzen"))

print("\nUruchamiam strumień okien czasowych")
query = sliding_window.writeStream \
    .format("console") \
    .outputMode("update") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()