# ESPN Play by Play Data Pipeline

## Overview

This pipeline ingests NCAA Men's Basketball play by play data from the ESPN API and stores it in AWS S3 for analytics and ML applications.

**Data Range:** November 3, 2025 -> Present (updated daily)

**Schedule:** Automated daily at 6 AM UTC (1 AM EST)

---

## Data Location

**S3 Bucket:** `s3://taketheliveunder-us-east-1/`

| Layer     | Path                                       | Format  | Purpose                       |
| --------- | ------------------------------------------ | ------- | ----------------------------- |
| Raw       | `raw/espn_pbp/game_date=YYYY-MM-DD/`       | JSON    | Source of truth, debugging    |
| Processed | `processed/espn_pbp/game_date=YYYY-MM-DD/` | Parquet | Analytics, ML, Athena queries |

### Example Paths

```
s3://taketheliveunder-us-east-1/raw/espn_pbp/game_date=2025-11-03/games_metadata.json
s3://taketheliveunder-us-east-1/raw/espn_pbp/game_date=2025-11-03/401704912_pbp.json
s3://taketheliveunder-us-east-1/processed/espn_pbp/game_date=2025-11-03/plays.parquet
```

---

## Data Schema (Processed Parquet)

| Column                | Type   | Description                              |
| --------------------- | ------ | ---------------------------------------- |
| `event_id`            | string | ESPN game identifier                     |
| `game_date`           | string | Game date (YYYY-MM-DD)                   |
| `home_team`           | string | Home team full name                      |
| `away_team`           | string | Away team full name                      |
| `play_id`             | string | Unique play identifier                   |
| `sequence_number`     | int    | Order of play in game                    |
| `period`              | int    | Period (1, 2, or OT)                     |
| `clock_display`       | string | Clock time (e.g., "15:32")               |
| `clock_seconds`       | int    | Seconds remaining in period              |
| `play_type`           | string | Play type (e.g., "TwoPointMiss", "Foul") |
| `play_text`           | string | Play description                         |
| `home_score`          | int    | Home score after play                    |
| `away_score`          | int    | Away score after play                    |
| `scoring_play`        | bool   | Whether points were scored               |
| `score_value`         | int    | Points scored (0, 1, 2, or 3)            |
| `team_id`             | string | Team involved in play                    |
| `team_name`           | string | Team name                                |
| `player_1_id`         | string | Primary player ID                        |
| `player_1_name`       | string | Primary player name                      |
| `player_2_id`         | string | Secondary player ID (assists, blocks)    |
| `player_2_name`       | string | Secondary player name                    |
| `coordinate_x`        | float  | Court X coordinate                       |
| `coordinate_y`        | float  | Court Y coordinate                       |
| `ingestion_timestamp` | string | When data was ingested (UTC)             |

---

## How to Access the Data

### Option 1: AWS CLI

```bash
# List available dates
aws s3 ls s3://taketheliveunder-us-east-1/processed/espn_pbp/

# Download a single day
aws s3 cp s3://taketheliveunder-us-east-1/processed/espn_pbp/game_date=2025-11-03/plays.parquet ./

# Download all processed data
aws s3 sync s3://taketheliveunder-us-east-1/processed/espn_pbp/ ./local_data/
```

### Option 2: Python (pandas + boto3)

```python
import pandas as pd

# Read single date
df = pd.read_parquet(
    "s3://taketheliveunder-us-east-1/processed/espn_pbp/game_date=2025-11-03/plays.parquet"
)

# Read multiple dates
import boto3
from io import BytesIO

s3 = boto3.client("s3")
bucket = "taketheliveunder-us-east-1"

# List all dates
response = s3.list_objects_v2(
    Bucket=bucket,
    Prefix="processed/espn_pbp/game_date=",
    Delimiter="/"
)

dates = [p["Prefix"].split("=")[1].rstrip("/") for p in response.get("CommonPrefixes", [])]
print(f"Available dates: {dates[:5]}...")  # First 5 dates
```

### Option 3: AWS Athena (SQL)

First, create an external table:

```sql
CREATE EXTERNAL TABLE espn_pbp (
    event_id STRING,
    home_team STRING,
    away_team STRING,
    play_id STRING,
    sequence_number INT,
    period INT,
    clock_display STRING,
    clock_seconds INT,
    play_type STRING,
    play_text STRING,
    home_score INT,
    away_score INT,
    scoring_play BOOLEAN,
    score_value INT,
    team_id STRING,
    team_name STRING,
    player_1_id STRING,
    player_1_name STRING,
    player_2_id STRING,
    player_2_name STRING,
    coordinate_x DOUBLE,
    coordinate_y DOUBLE,
    ingestion_timestamp STRING
)
PARTITIONED BY (game_date STRING)
STORED AS PARQUET
LOCATION 's3://taketheliveunder-us-east-1/processed/espn_pbp/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Load partitions
MSCK REPAIR TABLE espn_pbp;
```

Then query:

```sql
-- Total plays by date
SELECT game_date, COUNT(*) as total_plays
FROM espn_pbp
GROUP BY game_date
ORDER BY game_date;

-- Scoring plays for a specific game
SELECT clock_display, play_text, home_score, away_score
FROM espn_pbp
WHERE game_date = '2025-11-03'
  AND event_id = '401704912'
  AND scoring_play = true
ORDER BY sequence_number;
```

---

## Pipeline Architecture

```
┌─────────────────────┐
│  EventBridge        │
│  (Daily 6 AM UTC)   │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  Lambda Function    │
│  espn-pbp-daily-    │
│  ingestion          │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  ESPN API           │
│  (Scoreboard +      │
│   Play by Play)     │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  S3 Bucket          │
│  ├── raw/ (JSON)    │
│  └── processed/     │
│      (Parquet)      │
└─────────────────────┘
```

---

## AWS Resources

| Resource     | Name                         | Purpose               |
| ------------ | ---------------------------- | --------------------- |
| S3 Bucket    | `taketheliveunder-us-east-1` | Data storage          |
| Lambda       | `espn-pbp-daily-ingestion`   | Data ingestion        |
| Lambda Layer | `espn-pbp-dependencies`      | Python packages       |
| EventBridge  | `espn-pbp-daily-trigger`     | Daily schedule        |
| IAM Role     | `espn-pbp-lambda-role`       | Lambda permissions    |
| IAM Role     | `eventbridge-espn-pbp-role`  | Scheduler permissions |

---

### Manually Trigger for Specific Date

1. Go to Lambda -> `espn-pbp-daily-ingestion` -> Test
2. Use payload: `{"date": "2026-01-19"}`
3. Click Test

### Verify Data Exists

```bash
aws s3 ls s3://taketheliveunder-us-east-1/processed/espn_pbp/game_date=2026-01-19/
```

---

## Contact

**Pipeline Owner:** Nischal

**Last Updated:** January 19, 2026
