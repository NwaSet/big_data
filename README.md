# RailScope · Predicting train arrival delays in Belgium

RailScope predicts the arrival delay of a train at its **next station**. It assigns each arrival to one of five categories, ranging from early or on time to at least 15 minutes late. The live demonstration follows trains listed on the Namur departure board and groups them on the map by their next scheduled stop.

The project combines two data sources. Airflow and Spark prepare historical punctuality records from Infrabel for model training. Kafka delivers live observations from iRail to the prediction service, which applies the trained model and stores each prediction in Neo4j. The RailScope map reads the latest predictions from this graph.

## Running the project

The five steps below cover a first run using **January 2021** as the training dataset. For subsequent runs, see [Restarting with an existing model](#restarting-with-an-existing-model).

Run all commands in the same Bash session from the repository root, alongside [docker-compose.yml](docker-compose.yml). The host requires a running Docker engine, Docker Compose v2 or later, Python 3 and internet access. The containers provide Spark, Airflow and the machine learning dependencies.

### 1. Build the Docker images

Set the user ID for services that access local files and create the Neo4j credentials. The following commands preserve any existing credentials.

```bash
export AIRFLOW_UID="$(id -u)"
mkdir -p data
python3 - <<'PY'
import os
import secrets
from pathlib import Path

os.umask(0o077)
path = Path(".neo4j.env")
if not path.exists():
    with path.open("x") as file:
        file.write("NEO4J_AUTH=neo4j/" + secrets.token_urlsafe(24) + "\n")
PY
```

Keep `.neo4j.env` private and retain it for as long as the `neo4j-data` volume is in use. Generating a new password in this file does not change the password of an existing database.

Validate the configuration and build the four application images.

```bash
docker compose --profile programmes config --quiet &&
docker compose --profile programmes build airflow predictions producer consumer
```

Compose downloads the remaining images when their services first start. The optional `consumer` service archives Kafka messages and can remain stopped during the demonstration.

### 2. Prepare the Infrabel dataset

```bash
docker compose up -d airflow
```

Compose also starts Neo4j. Airflow runs Spark locally within its container, so this workflow does not require the separate `spark` service.

1. Open [Airflow](http://127.0.0.1:8081) and wait for the workflows (DAGs) to appear.
2. Enable [`infrabel_history`](airflow/dags/infrabel.py) if paused, then select **Trigger DAG**.
3. Set both `start_month` and `end_month` to `2021-01`, the default values, and start the run.
4. Wait for the **Success** status before proceeding to training.

The `download_month` task stores the raw CSV in the Bronze layer. The `clean_month` task uses Spark to standardise timestamps, match stations and remove duplicate records. It writes the resulting Parquet file to the Silver layer. Verify that both files exist and have a non-zero size.

```bash
ls -lh data/bronze/infrabel/2021-01.csv \
       data/silver/infrabel/month=2021-01/stops.parquet
```

For a five-year dataset, set `start_month` to `2021-01` and `end_month` to `2025-12`. Both endpoints are inclusive. Subsequent runs reuse existing non-empty CSV files and replace each monthly Parquet file after validation.

### 3. Train and evaluate the model

1. In [Airflow](http://127.0.0.1:8081), enable [`arrival_delay`](airflow/dags/arrival_delay.py) and select **Trigger DAG**.
2. Leave `retrain` set to `true` and start the run. The `train_and_evaluate` task reads **all months currently available** in the Silver layer.
3. Once the DAG reports **Success**, verify the published model and evaluation report.

```bash
ls -lh data/models/arrival_delay/current/model.joblib \
       data/models/arrival_delay/current/metrics.json
```

The `current` link points to the selected model version. Its `metrics.json` report records the dates and sample sizes for each split, the validation scores, the selected method and the test results. See [Model evaluation](#model-evaluation) for the selection criteria.

**Kafka is not required for training.** The second task, `predict_next_arrivals`, replays any eligible iRail observations available in `data/bronze/irail/`. It writes predictions to Neo4j and refreshes `data/models/arrival_delay/predictions.csv`. On a fresh installation, the CSV may contain only its header. This is expected when no eligible observations are available and does not prevent live prediction.

To repeat the replay with the published model, trigger the same DAG with `retrain` set to `false`.

### 4. Start Kafka and live prediction

```bash
docker compose --profile programmes up -d producer predictions kafka-ui
docker compose --profile programmes logs -f --tail=30 producer predictions
```

Compose starts Kafka automatically. The `kafka-init` service creates the `irail` topic if necessary and exits with status code 0 on success.

| Service | Expected behaviour |
| --- | --- |
| `producer` | Queries the Namur departure board and refreshes tracked trains approximately once per minute. Messages appear in the `irail` topic in [Kafka UI](http://localhost:8080). |
| `predictions` | Logs `Listening for iRail observations.` and loads the model on the first eligible observation. The message `Saved 1 predictions to Neo4j.` confirms a successful write. |

A prediction requires a confirmed departure followed by a pending arrival, with neither stop cancelled. The time to the first prediction therefore depends on rail traffic. Live predictions go directly to Neo4j. The CSV remains a snapshot of the last Airflow replay.

Press **Ctrl+C** to exit the log view. The containers continue running in the background.

### 5. View the RailScope map

```bash
docker compose up -d map
```

Open **[RailScope](http://127.0.0.1:8082)**. Select a station marker to inspect the trains approaching that station and their predicted delay categories. The search field accepts train identifiers and station names. The colour legend filters the displayed predictions.

The map refreshes every **30 seconds** and displays times in the `Europe/Brussels` time zone. The interface uses the following French status labels.

| Interface label | Interpretation |
| --- | --- |
| **En direct** (Live) | The map shows the latest prediction for each train observed in the past 15 minutes. |
| **Archive** | Neo4j is unavailable or has no recent observations. The map displays the latest Airflow CSV snapshot and its observation date. |
| **En attente** (Waiting) | Neither source contains a usable prediction. Check the producer and prediction logs from step 4. |
| **Hors ligne** (Offline) | The browser could not retrieve prediction data. Check the [local API](http://127.0.0.1:8082/api/predictions) and the `map` logs. |

## Model evaluation

The [training code](airflow/job/delay_model.py) pairs consecutive station calls for each train number and service date. It uses the departure delay at the preceding station, scheduled travel time, local arrival hour, weekday and destination coordinates. The target is the observed arrival delay at the next station.

The [station lookup table](airflow/job/station_lookup.csv) links [Infrabel operational points](https://opendata.infrabel.be/explore/dataset/operationele-punten-van-het-netwerk/) to the [iRail station register](https://github.com/iRail/stations). The model groups arrival delays into five categories.

| Arrival delay in seconds | Category |
| ---: | --- |
| ≤ 0 | Early or on time |
| 1–299 | Less than 5 minutes late |
| 300–599 | 5 to under 10 minutes late |
| 600–899 | 10 to under 15 minutes late |
| ≥ 900 | At least 15 minutes late |

The training pipeline samples up to 1.5 million eligible observations with a fixed random seed and a common sample limit per month. It splits service dates chronologically into training (approximately 60%), validation (20%) and test (20%) periods. This keeps the most recent dates separate for the final evaluation.

The pipeline compares two histogram-based gradient boosting models. The classifier predicts a category directly. The regressor predicts a delay in seconds, which the pipeline converts to a category. The pipeline selects the model with the higher validation **macro F1** score, which gives each category equal weight.

The test report compares the selected model with two baselines. One assigns the most frequent training category to every arrival. The other carries the previous departure delay forward. The confusion matrix lists observed categories by row and predicted categories by column, in the order shown above. The scores describe performance on the historical test period. Live performance on trains serving Namur requires a separate evaluation against observed arrivals.

## Verification and maintenance

### Inspect predictions in Neo4j

Open [Neo4j Browser](http://127.0.0.1:7474) and connect to `bolt://127.0.0.1:7687` as `neo4j`. The password follows `neo4j/` in `.neo4j.env`. The query below retrieves up to 50 recent predictions. Each relationship points from the departure station to the predicted next stop.

```cypher
MATCH journey = (:Station)-[p:PREDICTION]->(:Station)
WHERE p.observed_at >= datetime() - duration('PT15M')
RETURN journey ORDER BY p.observed_at DESC LIMIT 50
```

### Archive Kafka messages (optional)

After step 4, start the storage consumer to append messages to `kafka/data.jsonl`. Its consumer group, `stockage`, operates independently of `irail-arrival-predictions`. Kafka has a configured retention period of 24 hours.

```bash
docker compose --profile programmes up -d consumer
docker compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:19092 --describe --group stockage
```

### Run the map tests

The map server tests require Python 3.11 or later. They cover station coordinates, invalid locations and the fallback to archived predictions.

```bash
python3 -m unittest discover -s map
```

### Stop the services

```bash
docker compose --profile programmes down
```

This command preserves the local `data/` directory and Docker volumes. Adding `-v` removes the named volumes used by Neo4j, Kafka and Airflow.

### Restarting with an existing model

Once the images have been built, the following commands restart the live pipeline and [map](http://127.0.0.1:8082) using the existing `.neo4j.env` and `data/models/arrival_delay/current/model.joblib` files.

```bash
export AIRFLOW_UID="$(id -u)"
docker compose --profile programmes up -d producer predictions kafka-ui map
```

To add historical data or retrain the model, resume at step 2. The prediction service loads each newly published model on the next eligible observation.

## Troubleshooting

| Symptom | Recommended check |
| --- | --- |
| Airflow is unavailable or the DAGs are missing | Run `docker compose logs --tail=80 neo4j airflow`. Verify that Neo4j is healthy and both DAG files are present in `airflow/dags/`. |
| Airflow cannot write to `data/` | Check directory permissions, set `AIRFLOW_UID` as shown in step 1 and run `docker compose up -d airflow` again. |
| `No Silver history found` | Check the `clean_month` task and the Parquet output in step 2. |
| Insufficient training data | The dataset must contain at least five distinct service dates and the training split must include at least two delay categories. Add another month if necessary. |
| `Waiting for the first arrival_delay model.` | Verify the model file from step 3. The service checks for it every 30 seconds. |
| No messages in `irail` | Check the exit status of `kafka-init` and inspect the producer logs for iRail API errors. |
| Missing map tiles | Verify that the browser can access OpenStreetMap. |

Use the following commands to inspect container status and recent logs.

```bash
docker compose --profile programmes ps -a
docker compose --profile programmes logs --tail=50 kafka-init producer predictions map
```
## Author Of The Project :
- [Florian Samain](https://github.com/NwaSet).
- [Yohann Ducourtieux](https://github.com/Nhanyo).
