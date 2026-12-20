import json
import os

from confluent_kafka import Consumer

KAFKA = os.environ.get("KAFKA", "localhost:9092")

consumer = Consumer ({
    "bootstrap.servers": KAFKA,
    "group.id": "stockage", #Kafka remember where is stopped
    "auto.offset.reset": "earliest" # the first time start at the first enter
})

consumer.subscribe(["irail"]) # link at the good topic

try:
    while True:
        message = consumer.poll(1.5) 
        """
        wait up to 1.5 sec for a message,
        return None if no message is received
        """
        if message is None:
            continue
        data = json.loads(message.value().decode("utf-8"))

        with open("data.jsonl", "a", encoding="utf-8") as fichier:
            fichier.write(json.dumps(data, ensure_ascii=False) + "\n")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()