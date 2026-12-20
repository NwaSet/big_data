"""Local read-only map of the latest next-stop predictions."""

import base64
import csv
import json
import logging
import os
from datetime import datetime
from http.client import HTTPException
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT = ROOT / "data/models/arrival_delay/predictions.csv"
STATIONS = ROOT / "airflow/job/station_lookup.csv"
NEO4J = os.getenv("NEO4J_HTTP", "http://127.0.0.1:7474")
QUERY = """
MATCH (a:Station)-[p:PREDICTION]->(s:Station)
WHERE p.observed_at >= datetime() - duration('PT15M') AND p.observed_at <= datetime()
WITH p.train AS train, p, a, s ORDER BY p.observed_at DESC, p.scheduled_arrival DESC
WITH train, head(collect({origin: a, prediction: p, destination: s})) AS latest
WITH train, latest.origin AS a, latest.prediction AS p, latest.destination AS s
RETURN train, a.name AS from_station, s.station_id AS station_id, s.name AS station,
       s.latitude AS latitude, s.longitude AS longitude_gare, p.delay_band AS delay_band,
       toString(p.observed_at) AS observed_at, toString(p.scheduled_arrival) AS scheduledArrivalTime
"""


def credentials():
    value = os.getenv("NEO4J_AUTH")
    if not value:
        for line in (ROOT / ".neo4j.env").read_text().splitlines():
            if line.startswith("NEO4J_AUTH="):
                value = line.partition("=")[2].strip()
                break
    if not value or "/" not in value:
        raise ValueError("Missing NEO4J_AUTH")
    return base64.b64encode(value.replace("/", ":", 1).encode()).decode()


def live_rows():
    request = Request(
        f"{NEO4J}/db/neo4j/tx/commit",
        data=json.dumps({"statements": [{"statement": QUERY}]}).encode(),
        headers={"Content-Type": "application/json", "Authorization": "Basic " + credentials()},
    )
    with urlopen(request, timeout=4) as response:
        payload = json.load(response)
    if payload["errors"]:
        raise ValueError(payload["errors"][0]["code"])
    result = payload["results"][0]
    return [dict(zip(result["columns"], item["row"])) for item in result["data"]]


def read_csv(path):
    if not path.is_file():
        return []
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def coordinates(row):
    try:
        lat = float(row["latitude"])
        lon = float(row["longitude_gare"])
    except (KeyError, ValueError, TypeError):
        return None
    if -90 <= lat <= 90 and -180 <= lon <= 180 and (lat or lon):
        return lat, lon


def prepare(rows, stations):
    trains = []
    for row in rows:
        try:
            position = coordinates(row) or coordinates(stations.get(row["station_id"], {}))
            if not position or not row["station"] or not row["train"] or not row["delay_band"]:
                continue
            trains.append({
                "id": row["station_id"], "station": row["station"], "origin": row["from_station"],
                "train": row["train"].removeprefix("BE.NMBS."), "band": row["delay_band"],
                "lat": position[0], "lon": position[1],
                "observed": datetime.fromisoformat(row["observed_at"]).isoformat(),
                "arrival": datetime.fromisoformat(row["scheduledArrivalTime"]).isoformat(),
            })
        except (KeyError, ValueError, TypeError):
            continue
    return {"trains": trains, "skipped": len(rows) - len(trains)}


def predictions():
    try:
        rows = live_rows()
        reason = "empty"
    except (OSError, HTTPException, ValueError, KeyError, IndexError) as error:
        logging.warning("Neo4j unavailable: %s", error)
        rows = []
        reason = "offline"
    source = "live" if rows else "archive"
    if not rows:
        rows = read_csv(SNAPSHOT)
    stations = {row["station_id"]: row for row in read_csv(STATIONS)}
    return {"source": source, "fallback": reason if source == "archive" else None,
            **prepare(rows, stations)}


class MapHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=Path(__file__).parent / "static", **kwargs)

    def do_GET(self):
        if self.path != "/api/predictions":
            return super().do_GET()
        try:
            data = json.dumps(predictions(), allow_nan=False).encode()
        except (OSError, ValueError, KeyError, csv.Error):
            logging.exception("Cannot read prediction data")
            return self.send_error(503)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    with ThreadingHTTPServer((os.getenv("MAP_HOST", "127.0.0.1"), 8082), MapHandler) as server:
        print("Carte des retards → http://127.0.0.1:8082", flush=True)
        server.serve_forever()
