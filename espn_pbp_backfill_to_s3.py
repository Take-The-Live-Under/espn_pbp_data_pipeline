#!/usr/bin/env python3
"""
ESPN Play by Play Historical Backfill to S3

Fetches historical play by play data and uploads directly to S3.
Run this locally for the initial backfill (Nov 3rd 2025 to present).

Usage:
    # Set AWS credentials first (via aws configure or environment variables)
    export AWS_ACCESS_KEY_ID=your_key
    export AWS_SECRET_ACCESS_KEY=your_secret
    export AWS_DEFAULT_REGION=us-east-1

    # Run backfill
    python espn_pbp_backfill_to_s3.py --bucket taketheliveunder-data-lake

    # Custom date range
    python espn_pbp_backfill_to_s3.py --bucket taketheliveunder-data-lake --start-date 2025-11-03 --end-date 2025-11-10

Author: Nischal (Data Engineering Intern)
"""

import argparse
import io
import json
import logging
import sys
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta
from typing import Optional

import boto3
import pandas as pd
import requests
from botocore.exceptions import ClientError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# =============================================================================
# CONFIGURATION
# =============================================================================

ESPN_SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/scoreboard"
ESPN_SUMMARY_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/summary"

REQUEST_TIMEOUT = 30
REQUEST_DELAY = 0.5
MAX_RETRIES = 3
BACKOFF_FACTOR = 1.0
NCAA_D1_GROUP = 50

# S3 paths
RAW_PREFIX = "raw/espn_pbp"
PROCESSED_PREFIX = "processed/espn_pbp"

# =============================================================================
# LOGGING
# =============================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)


# =============================================================================
# DATA CLASSES
# =============================================================================

@dataclass
class PlayRecord:
    """Single play record for storage."""
    event_id: str
    game_date: str
    home_team: str
    away_team: str
    play_id: str
    sequence_number: int
    period: int
    clock_display: str
    clock_seconds: Optional[int]
    play_type_id: str
    play_type: str
    play_text: str
    home_score: int
    away_score: int
    scoring_play: bool
    score_value: int
    team_id: Optional[str]
    team_name: Optional[str]
    player_1_id: Optional[str]
    player_1_name: Optional[str]
    player_2_id: Optional[str]
    player_2_name: Optional[str]
    coordinate_x: Optional[float]
    coordinate_y: Optional[float]
    ingestion_timestamp: str


# =============================================================================
# HTTP CLIENT
# =============================================================================

def create_http_session() -> requests.Session:
    """Create HTTP session with retry logic."""
    session = requests.Session()

    retry_strategy = Retry(
        total=MAX_RETRIES,
        backoff_factor=BACKOFF_FACTOR,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"]
    )

    adapter = HTTPAdapter(max_retries=retry_strategy, pool_connections=10, pool_maxsize=10)
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return session


# =============================================================================
# ESPN API FUNCTIONS
# =============================================================================

def fetch_games_for_date(session: requests.Session, date_str: str) -> list[dict]:
    """Fetch all games for a specific date from ESPN Scoreboard API."""
    espn_date = date_str.replace("-", "")

    params = {
        "dates": espn_date,
        "limit": 500,
        "groups": NCAA_D1_GROUP
    }

    response = session.get(ESPN_SCOREBOARD_URL, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()

    data = response.json()
    events = data.get("events", [])

    games = []
    ingestion_ts = datetime.utcnow().isoformat() + "Z"

    for event in events:
        game = {
            "event_id": event.get("id"),
            "game_date": date_str,
            "status": event.get("status", {}).get("type", {}).get("name", ""),
            "status_description": event.get("status", {}).get("type", {}).get("description", ""),
            "ingestion_timestamp": ingestion_ts
        }

        competitions = event.get("competitions", [])
        if competitions:
            comp = competitions[0]
            venue = comp.get("venue", {})
            game["venue"] = venue.get("fullName")
            game["attendance"] = comp.get("attendance")

            for competitor in comp.get("competitors", []):
                team = competitor.get("team", {})
                if competitor.get("homeAway") == "home":
                    game["home_team"] = team.get("displayName", "")
                    game["home_team_abbrev"] = team.get("abbreviation", "")
                    game["home_score"] = competitor.get("score", "0")
                else:
                    game["away_team"] = team.get("displayName", "")
                    game["away_team_abbrev"] = team.get("abbreviation", "")
                    game["away_score"] = competitor.get("score", "0")

        games.append(game)

    return games


def fetch_play_by_play(session: requests.Session, event_id: str) -> dict:
    """Fetch complete play by play data for a specific game."""
    params = {"event": event_id}
    response = session.get(ESPN_SUMMARY_URL, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


def parse_clock_to_seconds(clock_display: str, period: int) -> Optional[int]:
    """Convert clock display (MM:SS) to seconds remaining."""
    if not clock_display:
        return None
    try:
        parts = clock_display.split(":")
        if len(parts) == 2:
            return int(parts[0]) * 60 + int(parts[1])
    except (ValueError, IndexError):
        pass
    return None


def parse_plays(pbp_data: dict, event_id: str, game_info: dict) -> list[PlayRecord]:
    """Parse play by play JSON into structured PlayRecord objects."""
    records = []
    plays = pbp_data.get("plays", [])
    ingestion_ts = datetime.utcnow().isoformat() + "Z"

    for play in plays:
        period_info = play.get("period", {})
        period = period_info.get("number", 0)
        clock_display = play.get("clock", {}).get("displayValue", "")

        team = play.get("team", {})
        team_id = team.get("id") if team else None
        team_name = team.get("displayName") if team else None

        coord = play.get("coordinate", {})
        coord_x = coord.get("x") if coord else None
        coord_y = coord.get("y") if coord else None

        participants = play.get("participants", [])
        p1_id, p1_name, p2_id, p2_name = None, None, None, None

        if participants:
            athlete1 = participants[0].get("athlete", {})
            p1_id = athlete1.get("id")
            p1_name = athlete1.get("displayName")
            if len(participants) > 1:
                athlete2 = participants[1].get("athlete", {})
                p2_id = athlete2.get("id")
                p2_name = athlete2.get("displayName")

        record = PlayRecord(
            event_id=event_id,
            game_date=game_info.get("game_date", ""),
            home_team=game_info.get("home_team", ""),
            away_team=game_info.get("away_team", ""),
            play_id=str(play.get("id", "")),
            sequence_number=play.get("sequenceNumber", 0),
            period=period,
            clock_display=clock_display,
            clock_seconds=parse_clock_to_seconds(clock_display, period),
            play_type_id=str(play.get("type", {}).get("id", "")),
            play_type=play.get("type", {}).get("text", ""),
            play_text=play.get("text", ""),
            home_score=play.get("homeScore", 0),
            away_score=play.get("awayScore", 0),
            scoring_play=play.get("scoringPlay", False),
            score_value=play.get("scoreValue", 0),
            team_id=team_id,
            team_name=team_name,
            player_1_id=p1_id,
            player_1_name=p1_name,
            player_2_id=p2_id,
            player_2_name=p2_name,
            coordinate_x=coord_x,
            coordinate_y=coord_y,
            ingestion_timestamp=ingestion_ts
        )
        records.append(record)

    return records


# =============================================================================
# S3 UPLOAD FUNCTIONS
# =============================================================================

def upload_json_to_s3(s3_client, bucket: str, key: str, data: dict) -> bool:
    """Upload JSON data to S3."""
    try:
        json_bytes = json.dumps(data, indent=2).encode("utf-8")
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=json_bytes,
            ContentType="application/json"
        )
        return True
    except ClientError as e:
        logger.error(f"Failed to upload {key}: {e}")
        return False


def upload_parquet_to_s3(s3_client, bucket: str, key: str, plays: list[PlayRecord]) -> bool:
    """Upload plays as Parquet to S3."""
    try:
        df = pd.DataFrame([asdict(p) for p in plays])

        # Convert to parquet in memory
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)

        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream"
        )
        return True
    except ClientError as e:
        logger.error(f"Failed to upload {key}: {e}")
        return False


# =============================================================================
# MAIN INGESTION LOGIC
# =============================================================================

def ingest_date_to_s3(
        http_session: requests.Session,
        s3_client,
        bucket: str,
        date_str: str
) -> dict:
    """Ingest all play by play data for a single date to S3."""

    stats = {
        "date": date_str,
        "games_found": 0,
        "games_processed": 0,
        "games_skipped": 0,
        "total_plays": 0,
        "errors": []
    }

    # Fetch games for date
    try:
        games = fetch_games_for_date(http_session, date_str)
        stats["games_found"] = len(games)
        logger.info(f"Found {len(games)} games for {date_str}")
    except requests.RequestException as e:
        logger.error(f"Failed to fetch games for {date_str}: {e}")
        stats["errors"].append(f"Scoreboard fetch failed: {str(e)}")
        return stats

    if not games:
        logger.info(f"No games found for {date_str}")
        return stats

    # Upload games metadata (raw)
    raw_key = f"{RAW_PREFIX}/game_date={date_str}/games_metadata.json"
    upload_json_to_s3(s3_client, bucket, raw_key, {"games": games})

    # Process each completed game
    all_plays = []

    for game in games:
        event_id = game.get("event_id")
        status = game.get("status", "")

        if status != "STATUS_FINAL":
            stats["games_skipped"] += 1
            continue

        logger.info(f"  Processing: {game.get('away_team', 'Away')} @ {game.get('home_team', 'Home')}")

        try:
            time.sleep(REQUEST_DELAY)
            pbp_data = fetch_play_by_play(http_session, event_id)

            # Upload raw PBP JSON
            raw_pbp_key = f"{RAW_PREFIX}/game_date={date_str}/{event_id}_pbp.json"
            upload_json_to_s3(s3_client, bucket, raw_pbp_key, pbp_data)

            # Parse plays
            plays = parse_plays(pbp_data, event_id, game)
            all_plays.extend(plays)

            stats["games_processed"] += 1

        except requests.RequestException as e:
            logger.error(f"Failed to fetch PBP for {event_id}: {e}")
            stats["errors"].append(f"PBP fetch failed for {event_id}: {str(e)}")

    # Upload processed plays as Parquet
    if all_plays:
        processed_key = f"{PROCESSED_PREFIX}/game_date={date_str}/plays.parquet"
        if upload_parquet_to_s3(s3_client, bucket, processed_key, all_plays):
            stats["total_plays"] = len(all_plays)
            logger.info(f"  Uploaded {len(all_plays)} plays to s3://{bucket}/{processed_key}")

    return stats


def run_backfill(bucket: str, start_date: str, end_date: str) -> list[dict]:
    """Run backfill for date range."""

    # Initialize clients
    http_session = create_http_session()
    s3_client = boto3.client("s3")

    # Verify bucket exists
    try:
        s3_client.head_bucket(Bucket=bucket)
        logger.info(f"S3 bucket verified: {bucket}")
    except ClientError as e:
        logger.error(f"Cannot access bucket {bucket}: {e}")
        sys.exit(1)

    # Parse dates
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")

    total_days = (end - start).days + 1
    logger.info(f"Starting backfill: {start_date} to {end_date} ({total_days} days)")

    results = []
    current = start
    day_num = 0

    while current <= end:
        day_num += 1
        date_str = current.strftime("%Y-%m-%d")

        logger.info(f"\n[{day_num}/{total_days}] Processing: {date_str}")

        stats = ingest_date_to_s3(http_session, s3_client, bucket, date_str)
        results.append(stats)

        current += timedelta(days=1)

    return results


def print_summary(results: list[dict], bucket: str) -> None:
    """Print summary of backfill run."""
    total_games = sum(r["games_found"] for r in results)
    total_processed = sum(r["games_processed"] for r in results)
    total_plays = sum(r["total_plays"] for r in results)
    total_errors = sum(len(r["errors"]) for r in results)

    print("\n" + "=" * 60)
    print("BACKFILL SUMMARY")
    print("=" * 60)
    print(f"Dates processed:    {len(results)}")
    print(f"Total games found:  {total_games}")
    print(f"Games processed:    {total_processed}")
    print(f"Total plays:        {total_plays}")
    print(f"Errors:             {total_errors}")
    print(f"\nS3 Location:        s3://{bucket}/")
    print(f"  Raw data:         s3://{bucket}/{RAW_PREFIX}/")
    print(f"  Processed data:   s3://{bucket}/{PROCESSED_PREFIX}/")

    if total_errors > 0:
        print("\nErrors encountered:")
        for r in results:
            for err in r["errors"]:
                print(f"  [{r['date']}] {err}")


# =============================================================================
# CLI
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="ESPN Play by Play Historical Backfill to S3"
    )

    parser.add_argument(
        "--bucket", "-b",
        required=True,
        help="S3 bucket name"
    )
    parser.add_argument(
        "--start-date", "-s",
        default="2025-11-03",
        help="Start date (YYYY-MM-DD), default: 2025-11-03"
    )
    parser.add_argument(
        "--end-date", "-e",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="End date (YYYY-MM-DD), default: today"
    )

    args = parser.parse_args()

    results = run_backfill(args.bucket, args.start_date, args.end_date)
    print_summary(results, args.bucket)


if __name__ == "__main__":
    main()