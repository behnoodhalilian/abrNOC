---

## `docs/architecture.md`

```markdown
# Architecture: MySQL → rsyslog → Kafka → Consumer → PostgreSQL

## Overview

This project implements a log pipeline with the following components:

- **MySQL**  
  Produces query and error logs into a local log file  
  (`/var/log/mysql/mysql.log`).

- **rsyslog**  
  Uses `imfile` to tail the MySQL log file and `omkafka` to publish
  each new line to Kafka.

- **Kafka**  
  Acts as a durable buffer and decouples log production from log
  consumption.

- **Kafka Consumer (Python)**  
  Subscribes to the Kafka topic, parses each incoming log line, and
  writes a structured representation into PostgreSQL.

- **PostgreSQL**  
  Serves as the final sink for logs and allows querying and analysis
  using SQL.

---

## Data flow

1. **MySQL general log**

   MySQL is configured with:

   ```ini
   general_log = ON
   general_log_file = /var/log/mysql/mysql.log
   log_output = FILE
   log_error = /var/log/mysql/error.log