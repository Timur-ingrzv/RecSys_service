\c recommendations

CREATE TABLE IF NOT EXISTS items (
    item_id INT PRIMARY KEY,
    item_name TEXT,
    category TEXT
);

CREATE TABLE IF NOT EXISTS rec_logs (
    show_id SERIAL PRIMARY KEY,
    user_id INT, 
    item_id INT,
    score NUMERIC,
    timestamp TIMESTAMPTZ,
    model_version TEXT
);

CREATE INDEX IF NOT EXISTS idx_logs_timestamp
            ON rec_logs (timestamp);

CREATE TABLE IF NOT EXISTS interactions (
    user_id INT NOT NULL,
    item_id INT NOT NULL,
    last_watch_dt TIMESTAMP NOT NULL,
    total_dur DOUBLE PRECISION,
    watched_pct DOUBLE PRECISION,
    label INT DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_interactions_date
ON interactions (last_watch_dt);

CREATE INDEX IF NOT EXISTS idx_interactions_user
ON interactions (user_id);