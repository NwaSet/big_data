from pyspark.sql import SparkSession
import os

spark = (
    SparkSession.builder
    .appName("iRail explore")
    .master("local[2]")
    .getOrCreate()
)

mergedDF = spark.read.option("mergeSchema", "true").parquet("/data/bronze/irail")
mergedDF.printSchema()
mergedDF.select("json").show(1, truncate=False, vertical=True)
mergedDF.show()
"""
+---------------+--------------------+
|          train|                json|
+---------------+--------------------+
|BE.NMBS.S614562|{"version": "1.4"...|
|BE.NMBS.S614562|{"version": "1.4"...|
|BE.NMBS.S614586|{"version": "1.4"...|
|BE.NMBS.S614586|{"version": "1.4"...|
| BE.NMBS.IC2435|{"version": "1.4"...|
|  BE.NMBS.L4964|{"version": "1.4"...|
|  BE.NMBS.L4964|{"version": "1.4"...|
| BE.NMBS.IC2113|{"version": "1.4"...|
| BE.NMBS.IC2413|{"version": "1.4"...|
| BE.NMBS.IC2413|{"version": "1.4"...|
| BE.NMBS.IC2113|{"version": "1.4"...|
|BE.NMBS.S614163|{"version": "1.4"...|
|BE.NMBS.S614163|{"version": "1.4"...|
|BE.NMBS.S614185|{"version": "1.4"...|
|BE.NMBS.S614185|{"version": "1.4"...|
| BE.NMBS.IC2135|{"version": "1.4"...|
|  BE.NMBS.L6064|{"version": "1.4"...|
| BE.NMBS.IC3835|{"version": "1.4"...|
| BE.NMBS.IC3813|{"version": "1.4"...|
| BE.NMBS.IC2513|{"version": "1.4"...|
+---------------+--------------------+
only showing top 20 rows
"""
## try to read the json column

from pyspark.sql import functions as F

messages = mergedDF.select("json").rdd.map(lambda row: row["json"])
schema_json = spark.read.json(messages).schema

trains = (
    mergedDF
    .withColumn("donnees", F.from_json("json", schema_json))
    .select("train", "donnees.*")
)

trains.printSchema()
trains.show(3, truncate=80, vertical=True)
"""
-RECORD 0---------------------------------------------------------------------------------------
 train       | BE.NMBS.S614562                                                                  
 stops       | {30, [{1, 0, 0, 1, 0, 1, http://irail.be/connections/8811726/20261118/S614562... 
 timestamp   | 1795006712                                                                       
 vehicle     | BE.NMBS.S614562                                                                  
 vehicleinfo | {http://irail.be/vehicle/S614562, 4.604778, 50.716267, BE.NMBS.S614562, 4562,... 
 version     | 1.4                                                                              
-RECORD 1---------------------------------------------------------------------------------------
 train       | BE.NMBS.S614562                                                                  
 stops       | {30, [{1, 0, 0, 1, 0, 1, http://irail.be/connections/8811726/20261118/S614562... 
 timestamp   | 1795006590                                                                       
 vehicle     | BE.NMBS.S614562                                                                  
 vehicleinfo | {http://irail.be/vehicle/S614562, 4.604778, 50.716267, BE.NMBS.S614562, 4562,... 
 version     | 1.4                                                                              
-RECORD 2---------------------------------------------------------------------------------------
 train       | BE.NMBS.S614586                                                                  
 stops       | {30, [{0, 0, 0, 0, 0, 0, http://irail.be/connections/8863115/20261118/S614586... 
 timestamp   | 1795006577                                                                       
 vehicle     | BE.NMBS.S614586                                                                  
 vehicleinfo | {http://irail.be/vehicle/S614586, 4.876144, 50.454843, BE.NMBS.S614586, 4586,... 
 version     | 1.4                                                                              
only showing top 3 rows
"""
arrets = trains.select("train", "timestamp", F.explode("stops.stop").alias("arret"))

arrets.select(
    "train",
    "timestamp",
    "arret.station",
    F.col("arret.stationinfo.locationX").alias("longitude_gare"),
    F.col("arret.stationinfo.locationY").alias("latitude_gare"),
    F.col("arret.arrivalDelay").cast("int").alias("retard_arrivee_s"),
    F.col("arret.departureDelay").cast("int").alias("retard_depart_s"),
    "arret.canceled",
).show(50, truncate=False)

"""
+---------------+----------+-------------------+--------------+-------------+----------------+---------------+--------+
|train          |timestamp |station            |longitude_gare|latitude_gare|retard_arrivee_s|retard_depart_s|canceled|
+---------------+----------+-------------------+--------------+-------------+----------------+---------------+--------+
|BE.NMBS.S614562|1795006712|Wavre              |4.604778      |50.716267    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Bierges-Walibi     |4.594746      |50.707772    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Limal              |4.575302      |50.69214     |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Ottignies          |4.56936       |50.673667    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Ceroux-Mousty      |4.569046      |50.659941    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Court-Saint-Étienne|4.565819      |50.645567    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Faux               |4.54926       |50.621826    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|La Roche (Brabant) |4.539157      |50.610338    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Villers-la-Ville   |4.533349      |50.578103    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Tilly              |4.552676      |50.558084    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Ligny              |4.566133      |50.511726    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Fleurus            |4.543741      |50.481927    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Lodelinsart        |4.462946      |50.432451    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Charleroi-Ouest    |4.436653      |50.410948    |0               |0              |1       |
|BE.NMBS.S614562|1795006712|Charleroi-Central  |4.438567      |50.40471     |0               |1200           |1       |
|BE.NMBS.S614562|1795006712|Couillet           |4.46851       |50.392718    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006712|Châtelet           |4.521861      |50.410103    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006712|Le Campinaire      |4.542787      |50.42383     |1260            |1260           |0       |
|BE.NMBS.S614562|1795006712|Farciennes         |4.55265       |50.429148    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006712|Aiseau             |4.584552      |50.429529    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006712|Tamines            |4.608823      |50.432235    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006712|Auvelais           |4.630532      |50.449197    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006712|Jemeppe-sur-Sambre |4.662632      |50.45095     |1320            |1320           |0       |
|BE.NMBS.S614562|1795006712|Moustier           |4.693807      |50.452748    |1320            |1320           |0       |
|BE.NMBS.S614562|1795006712|Franière           |4.733548      |50.439543    |1320            |1320           |0       |
|BE.NMBS.S614562|1795006712|Floreffe           |4.762368      |50.443328    |1380            |1380           |0       |
|BE.NMBS.S614562|1795006712|Flawinne           |4.806298      |50.456236    |1380            |1380           |0       |
|BE.NMBS.S614562|1795006712|Ronet              |4.82842       |50.457737    |1380            |1380           |0       |
|BE.NMBS.S614562|1795006712|Namur              |4.86222       |50.468794    |1380            |1380           |0       |
|BE.NMBS.S614562|1795006712|Jambes             |4.876144      |50.454843    |1440            |0              |0       |
|BE.NMBS.S614562|1795006590|Wavre              |4.604778      |50.716267    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Bierges-Walibi     |4.594746      |50.707772    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Limal              |4.575302      |50.69214     |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Ottignies          |4.56936       |50.673667    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Ceroux-Mousty      |4.569046      |50.659941    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Court-Saint-Étienne|4.565819      |50.645567    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Faux               |4.54926       |50.621826    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|La Roche (Brabant) |4.539157      |50.610338    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Villers-la-Ville   |4.533349      |50.578103    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Tilly              |4.552676      |50.558084    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Ligny              |4.566133      |50.511726    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Fleurus            |4.543741      |50.481927    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Lodelinsart        |4.462946      |50.432451    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Charleroi-Ouest    |4.436653      |50.410948    |0               |0              |1       |
|BE.NMBS.S614562|1795006590|Charleroi-Central  |4.438567      |50.40471     |0               |1200           |1       |
|BE.NMBS.S614562|1795006590|Couillet           |4.46851       |50.392718    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006590|Châtelet           |4.521861      |50.410103    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006590|Le Campinaire      |4.542787      |50.42383     |1260            |1260           |0       |
|BE.NMBS.S614562|1795006590|Farciennes         |4.55265       |50.429148    |1260            |1260           |0       |
|BE.NMBS.S614562|1795006590|Aiseau             |4.584552      |50.429529    |1260            |1260           |0       |
+---------------+----------+-------------------+--------------+-------------+----------------+---------------+--------+
"""