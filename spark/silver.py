from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("irail Silver")
    .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    .master("local[2]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("Warn")

mergedDF =(
    spark.readStream
    .schema("train STRING, json STRING")
    .parquet("/data/bronze/irail")
)
schema_json = """
    timestamp STRING,
    vehicleinfo STRUCT<number: STRING, locationX: STRING, locationY: STRING>,
    stops STRUCT <stop: ARRAY<STRUCT<
        station: STRING,
        stationinfo: STRUCT <id: STRING, locationX: STRING, locationY: STRING>,
        scheduledArrivalTime: STRING,
        scheduledDepartureTime: STRING,
        arrivalDelay: STRING,
        departureDelay: STRING,
        canceled: STRING
    >>>
"""
trains = (
    mergedDF
    .withColumn("donnees", F.from_json("json",schema_json))
    .select("train", "donnees.*")
)

def update (data, table, keys):
    path = f"/data/silver/{table}"
    session = data.sparkSession

    data.limit(0).write.format("delta").mode("ignore").save(path)

    fenetre = Window.partitionBy(*keys).orderBy(F.col("timestamp").desc())

    last = (
        data.dropna(subset=[*keys, "timestamp"])
        .withColumn("rang", F.row_number().over(fenetre))
        .filter(F.col("rang") == 1)
        .drop("rang")
    )
    last.createOrReplaceTempView("observation")
    
    correspondance = " AND ".join(f"s.{key} = n.{key}" for key in keys)

    session.sql(f""" 
        MERGE INTO delta.`{path}` AS s
        USING observation as n
        ON {correspondance}
        WHEN MATCHED AND n.timestamp > s.timestamp THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def treat_lot(lot, batch_id):
    lot = lot.withColumn("timestamp", F.col("timestamp").cast("long"))

    position = lot.select(
        "train",
        "timestamp",
        F.col("vehicleinfo.locationX"),
        F.col("vehicleinfo.locationY")
    )

    update(position, "position",["train"])

    arrets = (
        lot.select("train", "timestamp", F.col("vehicleinfo.number").alias("train_number"),
                   F.explode("stops.stop").alias("arret"))
        .select(
            "train",
            "timestamp",
            "train_number",
            F.col("arret.stationinfo.id").alias("station_id"),
            "arret.station",
            F.col("arret.stationinfo.locationX").alias("longitude_gare"),
            F.col("arret.stationinfo.locationY").alias("latitude"),
            F.col("arret.scheduledArrivalTime").cast("long").alias("scheduledArrivalTime"),
            F.col("arret.scheduledDepartureTime").cast("long").alias("scheduledDepartureTime"),
            F.col("arret.arrivalDelay").cast("int").alias("retard_arrive"),
            F.col("arret.departureDelay").cast("int").alias("retard_depart"),
            "arret.canceled",
        )
    )

    update(arrets, "arrets",["train","station"])



query = ( 
    trains.writeStream
    .foreachBatch(treat_lot)
    .option("checkpointLocation", "/data/checkpoints/silver_irail")
    .start()
)



try:
    query.awaitTermination()

finally:
    spark.stop()
