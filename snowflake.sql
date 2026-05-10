-- ============================================================
-- STEP 1: Create the Warehouse
-- ============================================================
CREATE WAREHOUSE IF NOT EXISTS NETFLIX_WH
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE;


-- ============================================================
-- STEP 2: Create the Database
-- ============================================================
CREATE DATABASE IF NOT EXISTS NETFLIX_DATA_DB;


-- ============================================================
-- STEP 3: Create the Schema
-- ============================================================
CREATE SCHEMA IF NOT EXISTS NETFLIX_DATA_DB.GOLD_LAYER;


-- ============================================================
-- STEP 4: Use the right context
-- ============================================================
USE WAREHOUSE NETFLIX_WH;
USE DATABASE NETFLIX_DATA_DB;
USE SCHEMA GOLD_LAYER;


-- ============================================================
-- STEP 5: Create dim_time
-- Static calendar dimension (2024–2030)
-- Loaded ONCE via atomic swap, never re-loaded if it exists
-- ============================================================
CREATE TABLE IF NOT EXISTS NETFLIX_DATA_DB.GOLD_LAYER.DIM_TIME (
    date_key      INT           NOT NULL PRIMARY KEY,  -- e.g. 20260506
    date          DATE          NOT NULL,
    year          INT,
    month         INT,
    day           INT,
    day_name      VARCHAR(10),
    day_of_week   INT,
    week_of_year  INT,
    quarter       INT,
    is_weekend    BOOLEAN
);


-- ============================================================
-- STEP 6: Create dim_source
-- Tracks which ingestion feed sent the data (NETFLIX-FEED-1..5)
-- Replaces dim_sensor from the original agricultural pipeline
-- ============================================================
CREATE TABLE IF NOT EXISTS NETFLIX_DATA_DB.GOLD_LAYER.DIM_SOURCE (
    source_id       VARCHAR(50)   NOT NULL PRIMARY KEY,  -- e.g. NETFLIX-FEED-3
    feed_type       VARCHAR(100),
    feed_version    VARCHAR(20)
);


-- ============================================================
-- STEP 7: Create dim_title
-- Descriptive attributes of each Netflix title
-- New dimension that didn't exist in the agricultural pipeline
-- ============================================================
CREATE TABLE IF NOT EXISTS NETFLIX_DATA_DB.GOLD_LAYER.DIM_TITLE (
    id                      VARCHAR(20)   NOT NULL PRIMARY KEY,  -- Netflix title ID
    title                   VARCHAR(500),
    type                    VARCHAR(10),     -- MOVIE or SHOW
    description             VARCHAR(2000),
    release_year            INT,
    age_certification       VARCHAR(10),
    runtime                 INT,             -- minutes
    genres                  VARCHAR(500),    -- stored as string e.g. ['drama','crime']
    production_countries    VARCHAR(500),
    seasons                 FLOAT,           -- NULL for movies
    imdb_id                 VARCHAR(20)
);


-- ============================================================
-- STEP 8: Create fact_title_scores
-- One row per ingestion event per title
-- Holds the measurable metrics: scores, votes, popularity
-- Replaces fact_sensor_readings from the agricultural pipeline
-- ============================================================
CREATE TABLE IF NOT EXISTS NETFLIX_DATA_DB.GOLD_LAYER.FACT_TITLE_SCORES (
    time_key            VARCHAR(20),     -- yyyyMMddHHmmss — when ingested
    date_key            INT,             -- FK → DIM_TIME
    id                  VARCHAR(20),     -- FK → DIM_TITLE
    source_id           VARCHAR(50),     -- FK → DIM_SOURCE
    imdb_score          FLOAT,
    imdb_votes          FLOAT,
    tmdb_popularity     FLOAT,
    tmdb_score          FLOAT
);


-- ============================================================
-- Replace STEP 9 in your snowflake_setup.sql with this
-- Grant permissions to a ROLE, not directly to a USER
-- ============================================================

-- First, check what role your user has (run this to see your current role)
SELECT CURRENT_ROLE(), CURRENT_USER();

-- Grant to SYSADMIN role (the standard role that owns objects in Snowflake)
GRANT USAGE  ON WAREHOUSE NETFLIX_WH                          TO ROLE ACCOUNTADMIN;
GRANT USAGE  ON DATABASE  NETFLIX_DATA_DB                     TO ROLE ACCOUNTADMIN;
GRANT USAGE  ON SCHEMA    NETFLIX_DATA_DB.GOLD_LAYER          TO ROLE ACCOUNTADMIN;
GRANT ALL    ON ALL TABLES IN SCHEMA NETFLIX_DATA_DB.GOLD_LAYER TO ROLE ACCOUNTADMIN;
GRANT CREATE TABLE ON SCHEMA NETFLIX_DATA_DB.GOLD_LAYER       TO ROLE ACCOUNTADMIN;

-- Also grant to ACCOUNTADMIN just in case
GRANT USAGE  ON WAREHOUSE NETFLIX_WH                          TO ROLE ACCOUNTADMIN;
GRANT USAGE  ON DATABASE  NETFLIX_DATA_DB                     TO ROLE ACCOUNTADMIN;
GRANT USAGE  ON SCHEMA    NETFLIX_DATA_DB.GOLD_LAYER          TO ROLE ACCOUNTADMIN;
GRANT ALL    ON ALL TABLES IN SCHEMA NETFLIX_DATA_DB.GOLD_LAYER TO ROLE ACCOUNTADMIN;
GRANT CREATE TABLE ON SCHEMA NETFLIX_DATA_DB.GOLD_LAYER       TO ROLE ACCOUNTADMIN;

-- Verify your setup is ready
SHOW TABLES IN SCHEMA NETFLIX_DATA_DB.GOLD_LAYER;
SHOW GRANTS ON SCHEMA NETFLIX_DATA_DB.GOLD_LAYER;
