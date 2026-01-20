import io
import json
import logging
import os
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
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
REQUEST_DELAY = 0.3
MAX_RETRIES = 3
BACKOFF_FACTOR = 0.5
NCAA_D1_GROUP = 50

RAW_PREFIX = "raw/espn_pbp"
PROCESSED_PREFIX = "processed/espn_pbp"

# =============================================================================
# LOGGING
# =============================================================================

log_level = os.environ.get("LOG_LEVEL", "INFO")
logger = logging.getLogger()
logger.setLevel(getattr(logging, log_level))

# =============================================================================
# DATA CLASSES
# =============================================================================

@dataclass
class PlayRecord:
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

def create_http_session():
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

def fetch_games_for_date(session, date_str):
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


def fetch_play_by_play(session, event_id):
    params = {"event": event_id}
    response = session.get(ESPN_SUMMARY_URL, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


def parse_clock_to_seconds(clock_display, period):
    if not clock_display:
        return None
    try:
        parts = clock_display.split(":")
        if len(parts) == 2:
            return int(parts[0]) * 60 + int(parts[1])
    except (ValueError, IndexError):
        pass
    return None


def parse_plays(pbp_data, event_id, game_info):
    records = []
    plays = pbp_data.get("plays", [])
    ingestion_ts = datetime.utcnow().isoformat() + "Z"
    
    for play in plays:
        period = play.get("period", {}).get("number", 0)
        clock_display = play.get("clock", {}).get("displayValue", "")
        team = play.get("team", {})
        coord = play.get("coordinate", {})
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
            team_id=team.get("id") if team else None,
            team_name=team.get("displayName") if team else None,
            player_1_id=p1_id,
            player_1_name=p1_name,
            player_2_id=p2_id,
            player_2_name=p2_name,
            coordinate_x=coord.get("x") if coord else None,
            coordinate_y=coord.get("y") if coord else None,
            ingestion_timestamp=ingestion_ts
        )
        records.append(record)
    return records

# =============================================================================
# S3 FUNCTIONS
# =============================================================================

def upload_json_to_s3(s3_client, bucket, key, data):
    try:
        json_bytes = json.dumps(data, indent=2).encode("utf-8")
        s3_client.put_object(Bucket=bucket, Key=key, Body=json_bytes, ContentType="application/json")
        return True
    except ClientError as e:
        logger.error(f"S3 upload failed for {key}: {e}")
        return False


def upload_parquet_to_s3(s3_client, bucket, key, plays):
    try:
        df = pd.DataFrame([asdict(p) for p in plays])
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)
        s3_client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue(), ContentType="application/octet-stream")
        return True
    except ClientError as e:
        logger.error(f"S3 upload failed for {key}: {e}")
        return False

# =============================================================================
# MAIN INGESTION
# =============================================================================

def ingest_date(http_session, s3_client, bucket, date_str):
    stats = {
        "date": date_str,
        "games_found": 0,
        "games_processed": 0,
        "total_plays": 0,
        "errors": []
    }
    
    try:
        games = fetch_games_for_date(http_session, date_str)
        stats["games_found"] = len(games)
        logger.info(f"Found {len(games)} games for {date_str}")
    except requests.RequestException as e:
        logger.error(f"Failed to fetch games: {e}")
        stats["errors"].append(str(e))
        return stats
    
    if not games:
        return stats
    
    raw_key = f"{RAW_PREFIX}/game_date={date_str}/games_metadata.json"
    upload_json_to_s3(s3_client, bucket, raw_key, {"games": games})
    
    all_plays = []
    
    for game in games:
        event_id = game.get("event_id")
        status = game.get("status", "")
        
        if status != "STATUS_FINAL":
            continue
        
        try:
            time.sleep(REQUEST_DELAY)
            pbp_data = fetch_play_by_play(http_session, event_id)
            
            raw_pbp_key = f"{RAW_PREFIX}/game_date={date_str}/{event_id}_pbp.json"
            upload_json_to_s3(s3_client, bucket, raw_pbp_key, pbp_data)
            
            plays = parse_plays(pbp_data, event_id, game)
            all_plays.extend(plays)
            stats["games_processed"] += 1
            
        except requests.RequestException as e:
            logger.error(f"Failed PBP for {event_id}: {e}")
            stats["errors"].append(f"{event_id}: {str(e)}")
    
    if all_plays:
        processed_key = f"{PROCESSED_PREFIX}/game_date={date_str}/plays.parquet"
        if upload_parquet_to_s3(s3_client, bucket, processed_key, all_plays):
            stats["total_plays"] = len(all_plays)
    
    return stats

# =============================================================================
# LAMBDA HANDLER
# =============================================================================

def lambda_handler(event, context):
    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        logger.error("S3_BUCKET environment variable not set")
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "S3_BUCKET not configured"})
        }
    
    if "date" in event:
        date_str = event["date"]
    else:
        yesterday = datetime.now(timezone.utc) - timedelta(days=1)
        date_str = yesterday.strftime("%Y-%m-%d")
    
    logger.info(f"Processing date: {date_str}, bucket: {bucket}")
    
    http_session = create_http_session()
    s3_client = boto3.client("s3")
    
    stats = ingest_date(http_session, s3_client, bucket, date_str)
    
    response_body = {
        "date": stats["date"],
        "games_found": stats["games_found"],
        "games_processed": stats["games_processed"],
        "total_plays": stats["total_plays"],
        "errors": stats["errors"]
    }
    
    if stats["errors"]:
        logger.warning(f"Completed with errors: {stats['errors']}")
        return {
            "statusCode": 207,
            "body": json.dumps(response_body)
        }
    
    logger.info(f"Success: {stats['games_processed']} games, {stats['total_plays']} plays")
    return {
        "statusCode": 200,
        "body": json.dumps(response_body)
    }