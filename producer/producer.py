"""Producteur Kafka : rejoue le dataset PaySim comme un flux de transactions JSON."""
import argparse, csv, json, time
from datetime import datetime, timezone
from confluent_kafka import Producer

p = argparse.ArgumentParser()
p.add_argument("--file", default="/data/paysim.csv")
p.add_argument("--topic", default="transactions")
p.add_argument("--bootstrap", default="kafka:29092")
p.add_argument("--rate", type=int, default=0, help="messages/s (0 = max)")
p.add_argument("--limit", type=int, default=0, help="nb max de messages (0 = tout)")
p.add_argument("--skip", type=int, default=0, help="ignorer les N premières lignes (reprise)")
args = p.parse_args()

producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 50,
                     "batch.size": 1_000_000, "compression.type": "lz4"})
start, n = time.time(), 0
with open(args.file) as f:
    for i, row in enumerate(csv.DictReader(f)):
        if i < args.skip:
            continue
        if args.limit and n >= args.limit:
            break
        row["transaction_id"] = str(i)
        row["timestamp"] = datetime.now(timezone.utc).isoformat()
        while True:
            try:
                producer.produce(args.topic, key=row["nameOrig"], value=json.dumps(row))
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        n += 1
        if args.rate:
            time.sleep(1 / args.rate)
        if n % (args.rate * 5 if args.rate else 500_000) == 0:
            print(f"{n} messages envoyés ({time.time() - start:.0f}s)", flush=True)
producer.flush()
print(f"Terminé : {n} messages en {time.time() - start:.0f}s", flush=True)
