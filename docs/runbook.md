# Runbook & Execution Notes

This document explains **how to run** the solution, **what to expect**
as output, and highlights the areas that received **extra attention**
during the implementation.

---

## 1. How to run the pipeline

### 1.1. Prepare databases and Kafka

1. **Start / install MySQL, Kafka, and PostgreSQL** on the target host.
2. **Enable MySQL general log**:

   ```ini
   # /etc/mysql/mysql.conf.d/mysqld.cnf
   [mysqld]
   general_log = ON
   general_log_file = /var/log/mysql/mysql.log
   log_output = FILE
   log_error = /var/log/mysql/error.log
   Then:
   sudo systemctl restart mysql

3. Create Kafka topic:
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic mysql-logs \
  --partitions 3 \
  --replication-factor 1

4.	Create PostgreSQL schema:
CREATE TABLE IF NOT EXISTS mysql_logs (
    id SERIAL PRIMARY KEY,
    log_time TIMESTAMP,
    level VARCHAR(16),
    source VARCHAR(64),
    db_name VARCHAR(64),
    message TEXT,
    raw_line TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

### 1.2. Configure rsyslog

1.	Place the rsyslog configuration:
sudo cp /path/to/repo/ansible/templates/mysql-to-kafka.conf.j2 \
        /etc/rsyslog.d/50-mysql-to-kafka.conf
Or use the Ansible playbook, which will render this template with the
correct values.

2. Restart rsyslog:
sudo systemctl restart rsyslog

Important: rsyslog must have access to /var/log/mysql/mysql.log
and the omkafka module must be installed and enabled.

### 1.3. Deploy and run the consumer

The recommended way is via Ansible.

1.	Update inventory & variables:
[logging-pipeline]
# ansible/inventory.ini
# ansible/group_vars/logging-pipeline.yml

2. Run the playbook:

cd ansible
ansible-playbook -i inventory.ini site.yml

This will:
	•	Install Python and rsyslog packages.
	•	Deploy the consumer to /opt/mysql-kafka-consumer/.
	•	Create a virtualenv and install dependencies.
	•	Write an .env file with runtime configuration.
	•	Install and start mysql-kafka-consumer.service via systemd.



## 2. Expected outputs

### 2.1. Kafka

	•	Topic: mysql-logs
	•	Command to quickly verify messages:
        kafka-console-consumer.sh \
          --bootstrap-server localhost:9092 \
          --topic mysql-logs \
         --from-beginning \
         --max-messages 10
You should see messages that correspond to MySQL log lines, e.g.:
    2025-12-18T12:34:56.789012Z  12 Query  SELECT * FROM t1;
Expected behavior: each new MySQL query or error should appear in
this topic as a separate message.

## 2.2. PostgreSQL
Check the mysql_logs table:

SELECT id, log_time, level, source, message
FROM mysql_logs
ORDER BY id DESC
LIMIT 20;


You should see:
	•	A row for each processed log line.
	•	log_time filled when the timestamp is successfully parsed.
	•	level set to INFO or ERROR.
	•	source values such as mysql:Query.
	•	raw_line always containing the original log text.

Expected behavior: when you run queries on MySQL, the corresponding
entries appear here with only a small delay (hundreds of milliseconds).



## 2.3. Consumer logs
Check the consumer service logs:
journalctl -u mysql-kafka-consumer.service -f

You should see lines like:
INFO mysql_kafka_consumer: Connected to PostgreSQL
INFO mysql_kafka_consumer: Inserted 100 records into PostgreSQL

Important: the consumer logs are the first place to look when
debugging failures (Kafka connectivity, PostgreSQL connectivity,
parsing issues, etc.).



## 3. Observations & focus areas
The following areas received extra attention during the
implementation:
	•	Configuration via environment variables
All runtime configuration (Kafka bootstrap servers, topic name,
PostgreSQL connection details, batch sizes, timeouts) is injected via
.env variables.
This avoids hard-coding and makes the consumer easy to reuse in
different environments.
	•	Batch insertion into PostgreSQL
The consumer accumulates records in memory and performs batch inserts
using execute_values.
This is much more efficient than inserting one row at a time.
	•	Graceful shutdown handling
The consumer catches SIGINT and SIGTERM and exits cleanly, closing
Kafka and PostgreSQL connections.
	•	Fallback to raw log storage
If a log line does not match the expected MySQL format, the consumer
still stores it in the raw_line column.
This ensures no data is silently dropped because of parser
assumptions.
	•	Separation of concerns
MySQL writes to a file, rsyslog is responsible for shipping logs, and
the consumer focuses only on transformation + persistence.
This keeps each component simple and replaceable.
	•	Automation with Ansible
Ansible is used to:
	•	configure rsyslog,
	•	deploy the consumer,
	•	and register it as a systemd service.
This demonstrates how the solution can be reproduced from scratch
on a clean host.



## 4. Known limitations & potential improvements
To keep the solution focused on the assignment, a few trade-offs were
accepted:
	•	Replication factor = 1 for Kafka
Suitable for a PoC, but in production this should be increased for
availability.
	•	Very simple log level detection
The level is inferred from message content ("error" → ERROR).
In production, structured logging or a more robust parser would be
preferable.
	•	Offset commit strategy
The consumer commits offsets after processing but does not implement a
full “exactly-once” pattern.
A production-grade solution should:
	•	commit offsets after successful DB writes,
	•	and consider a dead-letter topic for problematic records.
	•	Minimal monitoring
The PoC does not yet expose metrics (e.g. Prometheus).
In a real system, consumer lag, error rates, and throughput
should be monitored and alerted on.

## 5. Summary
	•	The pipeline demonstrates an end-to-end flow from MySQL to
PostgreSQL with Kafka and rsyslog in between.
	•	The solution focuses on:
	•	clean separation of components,
	•	configurability, and
	•	reproducible deployment.
	•	With relatively small extensions (HA Kafka, structured messages, more
advanced error handling), this PoC can be turned into a
production-ready logging pipeline.




