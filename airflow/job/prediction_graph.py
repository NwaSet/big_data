"""Write a batch of next-stop predictions to the local station graph."""

import os
from contextlib import contextmanager

from neo4j import GraphDatabase


UPSERT_PREDICTIONS = """
UNWIND $rows AS row
MERGE (origin:Station {station_id: row.from_station_id})
SET origin.name = row.from_station,
    origin.latitude = coalesce(toFloat(row.from_latitude), origin.latitude),
    origin.longitude = coalesce(toFloat(row.from_longitude), origin.longitude)
MERGE (destination:Station {station_id: row.station_id})
SET destination.name = row.station,
    destination.latitude = coalesce(toFloat(row.latitude), destination.latitude),
    destination.longitude = coalesce(toFloat(row.longitude_gare), destination.longitude)
MERGE (origin)-[prediction:PREDICTION {
    train: row.train,
    observed_at: datetime({epochSeconds: row.observed_at}),
    scheduled_arrival: datetime({epochSeconds: row.scheduledArrivalTime})
}]->(destination)
SET prediction.delay_band = row.delay_band,
    prediction.previous_delay_seconds = row.previous_delay,
    prediction.model_version = $model_version
RETURN count(prediction) AS saved
"""


@contextmanager
def prediction_driver():
    """Share the connection pool and initialize the station constraint once."""
    user, password = os.environ["NEO4J_AUTH"].split("/", 1)
    with GraphDatabase.driver(os.environ["NEO4J_URI"], auth=(user, password)) as driver:
        driver.execute_query(
            "CREATE CONSTRAINT station_id IF NOT EXISTS "
            "FOR (s:Station) REQUIRE s.station_id IS UNIQUE",
            database_="neo4j",
        )
        yield driver


def save_predictions(rows, model_version, driver):
    """Keep distinct observations and update the same edge on a retry."""
    if not rows:
        return
    result = driver.execute_query(
        UPSERT_PREDICTIONS, rows=rows, model_version=model_version, database_="neo4j"
    )
    print(f"Saved {result.records[0]['saved']} predictions to Neo4j.", flush=True)
