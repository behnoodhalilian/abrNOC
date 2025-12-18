import os
import sys
import logging
import signal
import time
import re
from datetime import datetime

import psycopg2
from psycopg2.extras import execute_values
from kafka import KafkaConsumer

# ------------------------------------------------------
# Logging setup
# ------------------------------------------------------
logger = logging.getLogger("mysql_kafka_consumer")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
formatter = logging.Formatter(
    "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
handler.setFormatter(formatter)
logger.addHandler(handler)


# ------------------------------------------------------
# Config from environment
# ------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "mysql-logs")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "mysql-logs-consumer")

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "logsdb")
PG_USER = os.getenv("PG_USER", "logsuser")
PG_PASSWORD = os.getenv("PG_PASSWORD", "logspass")

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "1000"))

# Regex for MySQL general log lines
MYSQL_LOG_REGEX = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}T[^\s]+)\s+"
    r"(?P<conn_id>\d+)\s+"
    r"(?P<cmd>\w+)\s+"
    r"(?P<msg>.*)$"
)


def parse_log_line(line: str):
    """
    Try to parse one MySQL log line.
    If the format does not match, we still store the raw line.
    """
    line = line.strip()
    if not line:
        return None

    m = MYSQL_LOG_REGEX.match(line)
    if not m:
        # Fall back to storing only the raw line
        return {
            "log_time": None,
            "level": "INFO",
            "source": "mysql",
            "db_name": None,
            "message": None,
            "raw_line": line,
        }

    ts_raw = m.group("ts")
    msg = m.group("msg")
    cmd = m.group("cmd")

    # Very simple level mapping based on message content
    level = "INFO"
    if "error" in msg.lower():
        level = "ERROR"

    try:
        log_time = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
    except Exception:
        log_time = None

    return {
        "log_time": log_time,
        "level": level,
        "source": f"mysql:{cmd}",
        "db_name": None,
        "message": msg,
        "raw_line": line,
    }


def get_pg_connection():
    """Create a new PostgreSQL connection."""
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def insert_batch(conn, records):
    """Insert a batch of parsed log records into PostgreSQL."""
    if not records:
        return

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO mysql_logs
                (log_time, level, source, db_name, message, raw_line)
            VALUES %s
            """,
            [
                (
                    r["log_time"],
                    r["level"],
                    r["source"],
                    r["db_name"],
                    r["message"],
                    r["raw_line"],
                )
                for r in records
            ],
        )
    conn.commit()


running = True


def handle_signal(sig, frame):
    """Signal handler for graceful shutdown."""
    global running
    logger.info("Received signal %s, shutting down gracefully...", sig)
    running = False


def main():
    global running

    # Register signal handlers
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    logger.info("Starting consumer: topic=%s, bootstrap=%s",
                KAFKA_TOPIC, KAFKA_BOOTSTRAP_SERVERS)

    # Connect to PostgreSQL with retry loop
    while True:
        try:
            pg_conn = get_pg_connection()
            logger.info("Connected to PostgreSQL")
            break
        except Exception as e:
            logger.error("Error connecting to PostgreSQL: %s", e)
            time.sleep(5)

    # Create Kafka consumer
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: v.decode("utf-8", errors="replace"),
    )

    batch = []

    try:
        while running:
            msg_pack = consumer.poll(timeout_ms=POLL_TIMEOUT_MS)
            for tp, messages in msg_pack.items():
                for message in messages:
                    line = message.value
                    parsed = parse_log_line(line)
                    if parsed is None:
                        continue
                    batch.append(parsed)

                    if len(batch) >= BATCH_SIZE:
                        try:
                            insert_batch(pg_conn, batch)
                            logger.info(
                                "Inserted %d records into PostgreSQL",
                                len(batch),
                            )
                            batch.clear()
                        except Exception as e:
                            logger.error("Error inserting batch: %s", e)
                            # Try to reconnect to PostgreSQL
                            try:
                                pg_conn.close()
                            except Exception:
                                pass
                            time.sleep(5)
                            pg_conn = get_pg_connection()

            # Flush remaining records if no new messages are received
            if batch and not msg_pack:
                try:
                    insert_batch(pg_conn, batch)
                    logger.info(
                        "Inserted %d records into PostgreSQL (flush)",
                        len(batch),
                    )
                    batch.clear()
                except Exception as e:
                    logger.error("Error inserting flush batch: %s", e)
                    try:
                        pg_conn.close()
                    except Exception:
                        pass
                    time.sleep(5)
                    pg_conn = get_pg_connection()

    finally:
        logger.info("Closing consumer...")
        try:
            consumer.close()
        except Exception:
            pass
        try:
            pg_conn.close()
        except Exception:
            pass
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    main()