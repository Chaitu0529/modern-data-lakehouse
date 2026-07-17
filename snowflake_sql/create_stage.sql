-- ============================================================
-- snowflake_sql/create_stage.sql
-- Step 4 of 6: External stages pointing to Azure Blob Storage.
--
-- HOW TO SET UP:
-- 1. Go to Azure Portal → Storage Account: mdlakehousechaithanya
-- 2. Left sidebar → Security + networking → Shared access signature
-- 3. Configure:
--      Allowed services:       Blob
--      Allowed resource types: Service, Container, Object
--      Allowed permissions:    Read, List
--      Expiry:                 2 years from today
-- 4. Click "Generate SAS and connection string"
-- 5. Copy the SAS token value (starts with st=...)
-- 6. Replace <PASTE_YOUR_SAS_TOKEN_HERE> below with the copied value
-- ============================================================

USE WAREHOUSE COMPUTE_WH;
USE DATABASE  WEATHER_LAKEHOUSE;
USE SCHEMA    WEATHER;

-- ── Gold stage ────────────────────────────────────────────────────────────────
CREATE OR REPLACE STAGE AZURE_GOLD_STAGE
    URL         = 'azure://mdlakehousechaithanya.blob.core.windows.net/gold/gold/'
    CREDENTIALS = (
        AZURE_SAS_TOKEN = '<PASTE_YOUR_SAS_TOKEN_HERE>'
    )
    FILE_FORMAT = FF_PARQUET
    COMMENT     = 'Gold container — gold/YYYY/MM/DD/weather_gold.parquet';

-- ── Processed stage ───────────────────────────────────────────────────────────
CREATE OR REPLACE STAGE AZURE_PROCESSED_STAGE
    URL         = 'azure://mdlakehousechaithanya.blob.core.windows.net/processed/silver/'
    CREDENTIALS = (
        AZURE_SAS_TOKEN = '<PASTE_YOUR_SAS_TOKEN_HERE>'
    )
    FILE_FORMAT = FF_PARQUET
    COMMENT     = 'Processed container — silver/YYYY/MM/DD/weather_silver.parquet';

-- ── Raw stage ─────────────────────────────────────────────────────────────────
CREATE OR REPLACE STAGE AZURE_RAW_STAGE
    URL         = 'azure://mdlakehousechaithanya.blob.core.windows.net/raw/weather/'
    CREDENTIALS = (
        AZURE_SAS_TOKEN = '<PASTE_YOUR_SAS_TOKEN_HERE>'
    )
    FILE_FORMAT = FF_JSON
    COMMENT     = 'Raw container — weather/YYYY/MM/DD/*.json';
