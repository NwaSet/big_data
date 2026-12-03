# Big Data

## 1. Build Docker images

Build producer and consumer images:

```bash
docker compose --profile programmes build producer consumer
```

Rebuild when the Dockerfile or dependencies change.

If Python files are mounted through volumes, rebuilding is not necessary after every code modification.

## 2. Start all services

Start Kafka, Kafbat UI, producer and consumer in the background:

```bash
docker compose up -d
docker compose --profile programmes up 
```

Kafbat UI: http://localhost:8080

## 3. Check Kafka

List existing topics:

```bash
docker compose exec kafka kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --list
```

## 4. Create Kafka topic

Create the `irail` topic if it does not already exist:

```bash
docker compose exec kafka kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create \
  --if-not-exists \
  --topic irail \
  --partitions 1 \
  --replication-factor 1
```

This command only needs to be executed once, unless the topic is deleted.

## 5. Check Producer and Consumer

View logs from both services:

```bash
docker compose logs -f producer consumer
```

View producer logs only:

```bash
docker compose logs -f producer
```

View consumer logs only:

```bash
docker compose logs -f consumer
```

Use `Ctrl+C` to exit the logs without stopping the containers.

## 6. Check Consumer Group

List consumer groups:

```bash
docker compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:19092 \
  --list
```

Describe the `stockage` group:

```bash
docker compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:19092 \
  --describe \
  --group stockage
```

This displays consumer offsets and lag.

## 7. Restart Services

After modifying Python scripts mounted through volumes:

```bash
docker compose restart producer consumer
```

After modifying Dockerfiles or dependencies:

```bash
docker compose --profile programmes up -d --build
```

## 8. Stop All Services

Stop and remove containers and networks:

```bash
docker compose --profile programmes down
```

Docker volumes are preserved unless the `-v` option is used.