# Snowflake Setup Guide — Phase 5

## Step 1: Find Your Snowflake Account Identifier

1. Log in to [app.snowflake.com](https://app.snowflake.com)
2. Click your username (bottom-left) → **Account**
3. Copy the **Account Identifier** — it looks like: `abc12345.us-east-1`
   - Do NOT include `.snowflakecomputing.com`
   - Just the part before `.snowflakecomputing.com`

## Step 2: Add Credentials to .env

Open `.env` and fill in the three empty Snowflake lines:

```
SNOWFLAKE_ACCOUNT=abc12345.us-east-1
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
```

Leave these as-is (already correct):
```
SNOWFLAKE_DATABASE=WEATHER_LAKEHOUSE
SNOWFLAKE_SCHEMA=WEATHER
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_ROLE=SYSADMIN
```

## Step 3: Generate an Azure SAS Token for the Stage

The Snowflake external stage needs a SAS token to read your Azure Blob containers.

1. Go to [portal.azure.com](https://portal.azure.com)
2. Navigate to: **Storage accounts** → `mdlakehousechaithanya`
3. Left sidebar → **Security + networking** → **Shared access signature**
4. Configure:
   - Allowed services: ✅ Blob
   - Allowed resource types: ✅ Container, ✅ Object
   - Allowed permissions: ✅ Read, ✅ List
   - Expiry: set 1 year from today
5. Click **Generate SAS and connection string**
6. Copy the **SAS token** value — starts with `sv=...`
   - Remove the leading `?` if present

## Step 4: Add SAS Token to create_stage.sql

Open `snowflake/create_stage.sql` and replace every occurrence of:
```
<PASTE_SAS_TOKEN_WITHOUT_LEADING_QUESTION_MARK>
```
with your actual SAS token value.

Example:
```sql
CREDENTIALS = (
    AZURE_SAS_TOKEN = 'sv=2022-11-02&ss=b&srt=co&sp=rl&se=2027-07-09T...'
)
```

## Step 5: Run the Pipeline

```bash
# Full run: DDL + load Silver + load Gold
python scripts/run_snowflake.py

# Skip DDL if already set up (faster reload):
python scripts/run_snowflake.py --no-ddl

# Validate credentials only (no connection):
python scripts/run_snowflake.py --dry-run
```

## Step 6: Verify in Snowflake UI

Run in a Snowflake worksheet:
```sql
USE DATABASE WEATHER_LAKEHOUSE;
USE SCHEMA WEATHER;

-- Check row counts
SELECT 'WEATHER_SILVER' AS tbl, COUNT(*) AS rows FROM WEATHER_SILVER
UNION ALL
SELECT 'WEATHER_GOLD',          COUNT(*)          FROM WEATHER_GOLD;

-- Preview gold data
SELECT * FROM V_DAILY_SUMMARY LIMIT 10;
SELECT * FROM V_CITY_STATS;
SELECT * FROM V_LATEST_READINGS;
```

## Expected Results

After a successful pipeline run with 5 cities:

| Table          | Expected rows |
|----------------|--------------|
| WEATHER_SILVER | 5            |
| WEATHER_GOLD   | 5            |

## Troubleshooting

| Error | Cause | Fix |
|-------|-------|-----|
| `250001 (08001): Could not connect` | Wrong account identifier | Remove `.snowflakecomputing.com` from SNOWFLAKE_ACCOUNT |
| `390100: Incorrect username or password` | Wrong credentials | Check SNOWFLAKE_USER and SNOWFLAKE_PASSWORD |
| `002003: Stage not found` | SAS token not added | Edit snowflake/create_stage.sql with your SAS token |
| `Stage has no Parquet files` | Azure upload not done | Run `py -3.11 scripts/_run_etl.py` first |
| `HADOOP_HOME unset` | PySpark on Windows | Use `py -3.11` not `python` for ETL runs |
