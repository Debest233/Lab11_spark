import os
import sys
import urllib.request
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_timestamp, count, sum


os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# --- AUTOMATYCZNA NAPRAWA HADOOPA NA WINDOWSIE ---
# Ten fragment automatycznie pobiera winutils.exe i hadoop.dll
hadoop_home = os.path.join(os.getcwd(), "hadoop")
bin_dir = os.path.join(hadoop_home, "bin")
os.makedirs(bin_dir, exist_ok=True)

winutils_path = os.path.join(bin_dir, "winutils.exe")
hadoop_dll_path = os.path.join(bin_dir, "hadoop.dll")

if not os.path.exists(winutils_path):
    print("Pobieranie brakującego pliku winutils.exe...")
    urllib.request.urlretrieve("https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe", winutils_path)

if not os.path.exists(hadoop_dll_path):
    print("Pobieranie brakującego pliku hadoop.dll...")
    urllib.request.urlretrieve("https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/hadoop.dll", hadoop_dll_path)

os.environ["HADOOP_HOME"] = hadoop_home
os.environ["PATH"] += os.pathsep + bin_dir

spark = SparkSession.builder \
    .appName("LAB11_StructuredStreaming") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print(f"\nWersja PySpark: {spark.version}")


schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

df = spark.readStream \
    .schema(schema) \
    .option("header", True) \
    .option("maxFilesPerTrigger", 1) \
    .csv("data/input_stream")

df = df.withColumn("event_time", to_timestamp(col("event_time")))

print(f"Czy DataFrame jest strumieniowy? {df.isStreaming}")

summary = df.filter(col("status") == "paid") \
    .groupBy("category") \
    .agg(
        count("*").alias("liczba_zdarzen"),
        sum("amount").alias("laczna_kwota")
    )

print("\nUruchamiam strumień w konsoli")
query = summary.writeStream \
    .format("console") \
    .outputMode("complete") \
    .start()

query.awaitTermination()