# abrNOC
abrNOC Task
# MySQL → Kafka → PostgreSQL Logging Pipeline

This repository contains a simple but extensible logging pipeline that:

1. Captures MySQL query & error logs into a file.
2. Ships those logs to Kafka via rsyslog (`imfile` + `omkafka`).
3. Consumes the Kafka messages and stores them in PostgreSQL in a structured format.

---

## High-level architecture

Data flow:

MySQL (query & error logs)  
→ log file (`/var/log/mysql/mysql.log`)  
→ rsyslog (`imfile` + `omkafka`)  
→ Kafka topic (`mysql-logs`)  
→ Python Kafka consumer  
→ PostgreSQL table (`mysql_logs`)

More details are documented in:

- `docs/architecture.md`
- `docs/perf-report.md`
- `docs/runbook.md`

---

## Prerequisites

For a minimal PoC, the target host should have:

- Ubuntu 22.04 (or similar)
- MySQL 8.x
- rsyslog with `imfile` and `omkafka` modules
- Kafka broker (and Zookeeper)
- PostgreSQL 14+
- Python 3.10+
- Ansible (for provisioning)

> Note: In a real environment, these components can be containerised with Docker.  
> For this assignment, the implementation assumes a single Linux node.

---

## 1. Enable MySQL logging

In MySQL configuration (e.g. `/etc/mysql/mysql.conf.d/mysqld.cnf`):

```ini
[mysqld]
general_log = ON
general_log_file = /var/log/mysql/mysql.log
log_output = FILE
log_error = /var/log/mysql/error.log