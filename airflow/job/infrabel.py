import argparse
import csv
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F


STATION_LOOKUP = Path(__file__).with_name("station_lookup.csv")
REQUIRED_COLUMNS = {
    "DATDEP", "TRAIN_NO", "PTCAR_NO", "PTCAR_LG_NM_NL", "THOP1_COD",
    "PLANNED_DATE_ARR", "PLANNED_TIME_ARR", "PLANNED_DATE_DEP", "PLANNED_TIME_DEP",
    "DELAY_ARR", "DELAY_DEP",
}


def scheduled_epoch(event):
    """transform the time and the date in timestamp"""
    date = F.col(f"PLANNED_DATE_{event}")
    time = F.col(f"PLANNED_TIME_{event}")
    return F.unix_timestamp(F.concat(date, F.lit(" "), time), "ddMMMyyyy H:mm:ss")


def clean_stops(spark, csv_path):

    # read the csv andt create a dataframe
    with csv_path.open(encoding="utf-8-sig") as source:
        header = source.readline()
    delimiter = csv.Sniffer().sniff(header, delimiters=",;").delimiter
    raw = spark.read.csv(
        str(csv_path), header=True, sep=delimiter, mode="FAILFAST",
        ignoreLeadingWhiteSpace=True, ignoreTrailingWhiteSpace=True,
    )
    missing = REQUIRED_COLUMNS.difference(raw.columns)
    if missing:
        raise ValueError(f"{csv_path.name} is missing columns: {sorted(missing)}")

    stations = spark.read.csv(str(STATION_LOOKUP), header=True)
    # select the column and change the name to correspond with the streaming
    records = raw.select(
        F.to_date("DATDEP", "ddMMMyyyy").alias("service_date"),
        F.col("TRAIN_NO").alias("train_number"),
        F.col("PTCAR_NO").alias("measurement_point"),
        F.col("PTCAR_LG_NM_NL").alias("source_station"),
        F.col("THOP1_COD").alias("measurement_type"),
        scheduled_epoch("ARR").alias("scheduledArrivalTime"),
        scheduled_epoch("DEP").alias("scheduledDepartureTime"),
        F.col("DELAY_ARR").cast("int").alias("retard_arrive"),
        F.col("DELAY_DEP").cast("int").alias("retard_depart"),
    ).dropna(subset=["service_date", "train_number", "measurement_point"])

    # join the station and the train and distinct
    return records.join(F.broadcast(stations), "measurement_point", "left").select(
        "service_date", "train_number", "measurement_point", "measurement_type",
        "station_id", F.coalesce("station", "source_station").alias("station"),
        "longitude_gare", "latitude",
        "scheduledArrivalTime", "scheduledDepartureTime", "retard_arrive", "retard_depart",
        F.lit(None).cast("string").alias("train"),
        F.lit(None).cast("long").alias("timestamp"),
        F.lit(None).cast("string").alias("canceled"),
    ).distinct()


def write_month(spark, csv_path, output_root):
    stops = clean_stops(spark, csv_path)
    output_root.mkdir(parents=True, exist_ok=True)
    destination = output_root / f"month={csv_path.stem}" / "stops.parquet"

    # Stage on the same filesystem. Readers see either the previous file or the complete new one.
    with TemporaryDirectory(prefix=".staging-", dir=output_root) as staging:
        parts = Path(staging) / "parts"
        stops.coalesce(1).write.parquet(str(parts), compression="snappy")
        parquet_file, = parts.glob("part-*.parquet")
        saved = spark.read.parquet(str(parquet_file))
        summary = saved.agg(
            F.count("*").alias("rows"),
            F.count("station_id").alias("matched_station_rows"),
            F.count("retard_arrive").alias("arrival_labels"),
            F.count("retard_depart").alias("departure_labels"),
            F.count(F.coalesce("scheduledArrivalTime", "scheduledDepartureTime")).alias("timed_rows"),
        ).first()
        if not summary.timed_rows or not (summary.arrival_labels or summary.departure_labels):
            raise ValueError(f"No usable schedules or delays in {csv_path.name}: {summary}")
        destination.parent.mkdir(exist_ok=True)
        parquet_file.replace(destination)
        print(f"Saved {destination}: {summary.asDict()}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv_path", type=Path)
    parser.add_argument("--output-root", type=Path, default=Path("/data/silver/infrabel"))
    args = parser.parse_args()
    spark = (SparkSession.builder.appName(f"Infrabel {args.csv_path.stem}")
             .config("spark.sql.session.timeZone", "Europe/Brussels")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        write_month(spark, args.csv_path, args.output_root)
    finally:
        spark.stop()
