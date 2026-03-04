import json
import time
from kafka import KafkaProducer
#####
KAFKA_SERVER = "localhost:9092"
TOPIC = "events"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("Starting producer...")

with open("../data/events_dirty.json", "r") as f:
    for line in f:
        try:
            event = json.loads(line.strip())
            producer.send(TOPIC, event)
        except:
            # send raw malformed line
            producer.send(TOPIC, line.strip())

        time.sleep(0.5)

producer.flush()
print("Streaming finished.")