-- Star schema for the weather pipeline. Safe to run more than once.

CREATE TABLE IF NOT EXISTS dim_city (
    city_key     SERIAL PRIMARY KEY,
    owm_city_id  INT UNIQUE NOT NULL,
    city_name    VARCHAR(100) NOT NULL,
    country_code CHAR(2) NOT NULL,
    latitude     NUMERIC(8,5),
    longitude    NUMERIC(8,5)
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key  INT PRIMARY KEY,        -- yyyymmdd
    full_date DATE UNIQUE NOT NULL,
    month     SMALLINT,
    quarter   SMALLINT,
    year      SMALLINT
);

CREATE TABLE IF NOT EXISTS dim_weather_condition (
    condition_key SERIAL PRIMARY KEY,
    owm_code      INT UNIQUE NOT NULL,
    main_group    VARCHAR(30) NOT NULL,
    description   VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS fact_weather_observation (
    city_key        INT NOT NULL REFERENCES dim_city,
    observed_at_utc TIMESTAMPTZ NOT NULL,
    date_key        INT NOT NULL REFERENCES dim_date,
    condition_key   INT NOT NULL REFERENCES dim_weather_condition,
    temperature_c   NUMERIC(5,2),
    humidity_pct    SMALLINT,
    pressure_hpa    SMALLINT,
    wind_speed_ms   NUMERIC(5,2),
    cloudiness_pct  SMALLINT,
    rain_1h_mm      NUMERIC(6,2) DEFAULT 0,
    PRIMARY KEY (city_key, observed_at_utc)
);

CREATE INDEX IF NOT EXISTS idx_fwo_date_city
    ON fact_weather_observation (date_key, city_key);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_city_weather AS
SELECT city_key, date_key,
       AVG(temperature_c) AS avg_temp,
       AVG(humidity_pct)  AS avg_humidity,
       SUM(rain_1h_mm)    AS total_rain_mm
FROM fact_weather_observation
GROUP BY city_key, date_key;
