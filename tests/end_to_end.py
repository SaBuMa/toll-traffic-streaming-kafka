"""End-to-end check on a real Kafka broker and a real MySQL database.

It runs the producer and the consumer twice, stopping the consumer in between:

    round 1:  send 200 events -> start the consumer -> stop it
    round 2:  send  50 events -> start the consumer -> stop it

After each round the new rows in MySQL must be exactly the events that were
sent: none lost, none duplicated, none changed. Round 2 proves that a restarted
consumer continues from its bookmark.

It uses its own topic, so events already in Kafka don't interfere, but it does
add 250 simulated rows to the livetolldata table.

Needs the broker, the schema and the variables of .env (see the README):
    python3 tests/end_to_end.py
"""
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import mysql.connector

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src" / "enhanced"))

from transform import parse_message  # noqa: E402

ROUNDS = (200, 50)
TIMEOUT = 90  # seconds for the consumer to load one round

run_id = f"toll-e2e-{int(time.time())}"
ENV = {**os.environ, "TOPIC": run_id, "KAFKA_TOPIC": run_id, "KAFKA_GROUP_ID": run_id}
BROKER = ENV.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def read_table():
    """Return every row of livetolldata with the number of times it appears."""
    connection = mysql.connector.connect(
        host=ENV["MYSQL_HOST"], port=int(ENV.get("MYSQL_PORT", "3306")),
        user=ENV.get("MYSQL_USER", "root"), password=ENV["MYSQL_PASSWORD"],
        database=ENV.get("MYSQL_DATABASE", "tolldata"),
    )
    cursor = connection.cursor()
    cursor.execute("SELECT `timestamp`, vehicle_id, vehicle_type, toll_plaza_id FROM livetolldata")
    rows = Counter((str(when), vehicle, kind, plaza) for when, vehicle, kind, plaza in cursor)
    cursor.close()
    connection.close()
    return rows


def produce(count):
    """Run the producer and return the rows that MySQL should receive."""
    result = subprocess.run(
        [sys.executable, "src/enhanced/producer.py", "--count", str(count), "--max-delay", "0",
         "--topic", run_id, "--bootstrap-servers", BROKER],
        cwd=REPO, env=ENV, stderr=subprocess.PIPE, text=True, timeout=TIMEOUT,
    )
    if result.returncode != 0:
        sys.exit(f"The producer failed:\n{result.stderr}")
    sent = [line.split(" -> ", 1)[1] for line in result.stderr.splitlines() if " -> " in line]
    assert len(sent) == count, f"the producer reported {len(sent)} events instead of {count}"
    return Counter(parse_message(message) for message in sent)


def consume(expected_total):
    """Run the consumer until the table has the expected rows, then press Ctrl+C."""
    consumer = subprocess.Popen([sys.executable, "src/enhanced/consumer.py"], cwd=REPO, env=ENV)
    try:
        deadline = time.time() + TIMEOUT
        while sum(read_table().values()) < expected_total and time.time() < deadline:
            if consumer.poll() is not None:
                sys.exit("The consumer stopped before loading the events")
            time.sleep(1)
        time.sleep(3)  # leave time for any unexpected extra rows to appear
    finally:
        if consumer.poll() is None:
            consumer.send_signal(signal.SIGINT)
        try:
            exit_code = consumer.wait(timeout=30)
        except subprocess.TimeoutExpired:
            consumer.kill()
            exit_code = "none, it had to be killed"
    if exit_code != 0:
        sys.exit(f"The consumer did not shut down cleanly (exit code: {exit_code})")


def main():
    subprocess.run(["./scripts/create_topic.sh"], cwd=REPO, env=ENV, check=True)
    before = read_table()
    expected = Counter()
    for number, count in enumerate(ROUNDS, start=1):
        expected += produce(count)
        consume(sum((before + expected).values()))
        loaded = read_table() - before
        if loaded != expected:
            sys.exit(f"[FAIL] round {number}: {sum((expected - loaded).values())} rows missing, "
                     f"{sum((loaded - expected).values())} rows unexpected")
        print(f"[PASS] round {number}: {count} events sent, "
              f"{sum(loaded.values())} rows in total, all identical to the events", flush=True)


if __name__ == "__main__":
    main()
