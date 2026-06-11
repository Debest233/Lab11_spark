import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_timestamp

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# Podpinamy Hadoopa
hadoop_home = os.path.join(os.getcwd(), "hadoop")
os.environ["HADOOP_HOME"] = hadoop_home
os.environ["PATH"] += os.pathsep + os.path.join(hadoop_home, "bin")

spark = SparkSession.builder.appName("LAB11_Checkpointing").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

df = spark.readStream.schema(schema).option("header", True).csv("data/input_stream")
df = df.withColumn("event_time", to_timestamp(col("event_time")))

# Filtrujemy tylko transakcje > 100
filtered_df = df.filter(col("amount") > 100.0)

print("\nZapis strumieniowy do plików CSV")


query = filtered_df.writeStream \
    .format("csv") \
    .outputMode("append") \
    .option("path", "data/output_stream") \
    .option("checkpointLocation", "checkpoints/lab11") \
    .start()

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nZatrzymano strumień. Przystępuję do odczytu Batchowego (statycznego)...")

    # ODCZYT BATCHOWY ZAPISANYCH WYNIKÓW
    batch_df = spark.read.csv("data/output_stream", header=True, inferSchema=True)
    liczba = batch_df.count()
    print(f"\nLiczba wszystkich zapisanych rekordów w folderze output: {liczba}")
    batch_df.show(5)

    print("Zadanie 5 zakończone!")
    spark.stop()