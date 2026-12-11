-- Demo data for docs/demo.md: a fictional travel company, built to show every
-- part of the pipeline. Run as a role that can create databases, such as
-- ACCOUNTADMIN on a trial account. Safe to drop afterwards:
--   DROP DATABASE LAKEFREIGHT_DEMO; DROP DATABASE LAKEFREIGHT_DEMO_SECURE;
--
--   CATALOG.HOTEL_DIM      200 rows, no personal data       -> INTERNAL zone
--   CRM.TRAVELER         1,000 rows, names, emails, birthdays -> PII zone
--   BOOKINGS.RESERVATION 60,000 rows, tokenized passports    -> RESTRICTED zone,
--                        3 of whose tokens are missing from the cross-reference
--   WEB.CLICK_EVENTS    100,000 rows, still being written     -> INTERNAL zone, chunked,
--                        read as of a snapshot, then caught up with a delta pass

CREATE OR REPLACE DATABASE LAKEFREIGHT_DEMO COMMENT = 'lakefreight demo; safe to drop';
CREATE SCHEMA LAKEFREIGHT_DEMO.CATALOG;
CREATE SCHEMA LAKEFREIGHT_DEMO.CRM;
CREATE SCHEMA LAKEFREIGHT_DEMO.BOOKINGS;
CREATE SCHEMA LAKEFREIGHT_DEMO.WEB;
CREATE OR REPLACE DATABASE LAKEFREIGHT_DEMO_SECURE COMMENT = 'lakefreight demo; safe to drop';

CREATE TABLE LAKEFREIGHT_DEMO.CATALOG.HOTEL_DIM (
  HOTEL_ID NUMBER(38,0), HOTEL_NAME VARCHAR(200), CITY VARCHAR(100), LISTED_AT TIMESTAMP_NTZ(3)
) AS
SELECT SEQ4(), 'Hotel ' || SEQ4(), ARRAY_CONSTRUCT('Lisbon', 'Kyoto', 'Denver', 'Cairo')[SEQ4() % 4]::VARCHAR,
       DATEADD(day, SEQ4(), '2015-01-01'::TIMESTAMP_NTZ(3))
FROM TABLE(GENERATOR(ROWCOUNT => 200));

CREATE TABLE LAKEFREIGHT_DEMO.CRM.TRAVELER (
  TRAVELER_ID NUMBER(38,0), FULL_NAME VARCHAR(200), EMAIL VARCHAR(200), DATE_OF_BIRTH DATE, PREFERENCES VARIANT
) AS
SELECT SEQ4(), 'Traveler ' || SEQ4(), 'traveler' || SEQ4() || '@example.com',
       DATEADD(day, -(SEQ4() * 7 + 7000), '2026-01-01'::DATE),
       OBJECT_CONSTRUCT('seat', IFF(SEQ4() % 2 = 0, 'aisle', 'window'), 'nights_booked', SEQ4() % 30)
FROM TABLE(GENERATOR(ROWCOUNT => 1000));

-- Two years of growing volume, 37 rows with no load time, 5 with no passport token,
-- and 3 whose token is missing from the cross-reference.
CREATE TABLE LAKEFREIGHT_DEMO.BOOKINGS.RESERVATION (
  RESERVATION_ID NUMBER(38,0), PASSPORT_NUMBER VARCHAR(64), NIGHTS NUMBER(5,0),
  CHECKIN_DATE DATE, LOAD_TS TIMESTAMP_NTZ(3)
) CLUSTER BY (LOAD_TS) AS
WITH g AS (SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 60000)))
SELECT N,
       CASE WHEN N < 5 THEN NULL WHEN N < 8 THEN 'TOK_UNKNOWN' ELSE 'TOK_' || (N % 100) END,
       1 + N % 14,
       DATEADD(day, FLOOR(SQRT(N / 60000) * 730)::INT, '2024-01-01'::DATE),
       IFF(N BETWEEN 100 AND 136, NULL,
           DATEADD(second, FLOOR(SQRT(N / 60000) * 730 * 86400)::INT, '2024-01-01'::TIMESTAMP_NTZ(3)))
FROM g;

-- Still being written: change tracking on, so the delta pass can read what changed.
CREATE TABLE LAKEFREIGHT_DEMO.WEB.CLICK_EVENTS (
  EVENT_ID NUMBER(38,0), TRAVELER_ID NUMBER(38,0), EVENT_TS TIMESTAMP_TZ(3), PAYLOAD VARIANT
) CLUSTER BY (EVENT_TS) CHANGE_TRACKING = TRUE DATA_RETENTION_TIME_IN_DAYS = 1 AS
SELECT SEQ4(), SEQ4() % 1000,
       DATEADD(second, SEQ4() * 600, '2025-01-01 00:00:00 -05:00'::TIMESTAMP_TZ(3)),
       OBJECT_CONSTRUCT('page', '/hotel/' || (SEQ4() % 200), 'ms', SEQ4() % 5000)
FROM TABLE(GENERATOR(ROWCOUNT => 100000));

-- Passport tokens and their clear values, in a separate database only the
-- RESTRICTED role can read. TOK_UNKNOWN is left out on purpose.
CREATE TABLE LAKEFREIGHT_DEMO_SECURE.PUBLIC.TOKEN_XREF (TOKEN_VALUE VARCHAR(64), CLEAR_VALUE VARCHAR(64)) AS
SELECT 'TOK_' || SEQ4(), 'P' || LPAD(SEQ4()::VARCHAR, 8, '0') FROM TABLE(GENERATOR(ROWCOUNT => 100));
