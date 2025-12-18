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