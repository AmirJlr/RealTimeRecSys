-- =========================================================
-- Recommender System - PostgreSQL Init Script
-- =========================================================

-- ---------------------------------------------------------
-- 1. Create user
-- ---------------------------------------------------------
CREATE USER rec_user WITH PASSWORD 'rec_pass';


-- ---------------------------------------------------------
-- 2. Create database and set owner
-- ---------------------------------------------------------
CREATE DATABASE rec_db OWNER rec_user;

-- Set default timezone for the database
ALTER DATABASE rec_db SET timezone TO 'Asia/Tehran';



-- ---------------------------------------------------------
-- 3. Connect to database
-- ---------------------------------------------------------
\connect rec_db;

-- ---------------------------------------------------------
-- 4. Permissions
-- ---------------------------------------------------------
GRANT ALL PRIVILEGES ON DATABASE rec_db TO rec_user;
GRANT ALL PRIVILEGES ON SCHEMA public TO rec_user;

ALTER DEFAULT PRIVILEGES IN SCHEMA public
GRANT ALL ON TABLES TO rec_user;



-- =========================================================
-- 5. Tables
-- =========================================================

-- ---------------------------------------------------------
-- 5.1 Real-time recommendations (Spark sink)
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS recommendations (
    window_start      TIMESTAMP NOT NULL,
    window_end        TIMESTAMP NOT NULL,
    rank              INT       NOT NULL,
    item_id           TEXT      NOT NULL,
    item_category     TEXT,
    item_brand        TEXT,
    total_score       DOUBLE PRECISION,
    event_count       INT,
    unique_users      INT,
    avg_rating        DOUBLE PRECISION,
    avg_price         DOUBLE PRECISION, 
    engagement_rate   DOUBLE PRECISION,
    processed_at      TIMESTAMP NOT NULL DEFAULT NOW(),

    
    CONSTRAINT recommendations_pk
        PRIMARY KEY (window_start, item_id) 
);

ALTER TABLE recommendations OWNER TO rec_user;



-- ---------------------------------------------------------
-- 5.2 Historical / analytics recommendations (Spark sink)
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS recommendations_analytics (
    window_start      TIMESTAMP NOT NULL,
    window_end        TIMESTAMP NOT NULL,
    rank              INT, 
    item_id           TEXT      NOT NULL,
    item_category     TEXT,
    item_brand        TEXT,
    total_score       DOUBLE PRECISION,
    event_count       INT,
    unique_users      INT,
    avg_rating        DOUBLE PRECISION,
    avg_price         DOUBLE PRECISION, 
    engagement_rate   DOUBLE PRECISION,
    processed_at      TIMESTAMP NOT NULL
);

ALTER TABLE recommendations_analytics OWNER TO rec_user;


-- =========================================
-- 5.3 Daily Popularity (Batch Aggregation Table - AIRFLOW)
-- =========================================

CREATE TABLE IF NOT EXISTS daily_popularity (
    day DATE NOT NULL,
    item_id TEXT NOT NULL,
    item_category TEXT,
    item_brand TEXT,
    total_score DOUBLE PRECISION,
    total_events BIGINT,
    unique_users BIGINT,
    avg_rating DOUBLE PRECISION,
    processed_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (day, item_id)
);

ALTER TABLE daily_popularity OWNER TO rec_user;



-- =========================================================
-- 6. Indexes
-- =========================================================

-- ------------------------
-- Recommendations indexes
-- ------------------------
CREATE INDEX IF NOT EXISTS idx_recommendations_window_end
    ON recommendations (window_end DESC);

CREATE INDEX IF NOT EXISTS idx_recommendations_rank
    ON recommendations (rank);

CREATE INDEX IF NOT EXISTS idx_recommendations_item
    ON recommendations (item_id);

CREATE INDEX IF NOT EXISTS idx_recommendations_category
    ON recommendations (item_category);

CREATE INDEX IF NOT EXISTS idx_recommendations_processed_at
    ON recommendations (processed_at);


-- ------------------------
-- Analytics indexes
-- ------------------------
CREATE INDEX IF NOT EXISTS idx_reco_analytics_window
    ON recommendations_analytics (window_end);

CREATE INDEX IF NOT EXISTS idx_reco_analytics_item
    ON recommendations_analytics (item_id);



CREATE INDEX IF NOT EXISTS idx_daily_popularity_day
    ON daily_popularity (day);

CREATE INDEX IF NOT EXISTS idx_daily_popularity_score
    ON daily_popularity (total_score DESC);

