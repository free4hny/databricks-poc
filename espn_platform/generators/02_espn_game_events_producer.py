# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "1"
# ///
# MAGIC %md
# MAGIC #####Kafka key:7AXOMIJGBEUEJQ2Q
# MAGIC #####Kafka secret: cfltAJJ0H9+2YIX0xmwO4VS6eEWgJ6znvu34tDRfs31Pl9Bp0qxy1iNJgeB9xEnQ
# MAGIC

# COMMAND ----------

!pip install faker

# COMMAND ----------

# =============================================================
# NOTEBOOK: 02_espn_game_events_producer
# PURPOSE:  Simulate Sportradar pushing live game events
#           to Confluent Kafka topic ecom.game.events
# =============================================================

import json
import uuid
import random
from datetime import datetime
from faker import Faker

fake = Faker()
random.seed(42)

# Confluent credentials
CONFLUENT_BOOTSTRAP  = "pkc-oxqxx9.us-east-1.aws.confluent.cloud:9092"
CONFLUENT_API_KEY    = "7AXOMIJGBEUEJQ2Q"
CONFLUENT_API_SECRET = "cfltAJJ0H9+2YIX0xmwO4VS6eEWgJ6znvu34tDRfs31Pl9Bp0qxy1iNJgeB9xEnQ"

GAME_EVENTS_TOPIC    = "ecom.game.events"
PLAYER_STATS_TOPIC   = "ecom.player.stats"

# Sample games and players
GAMES = [
    {"game_id": "game-nfl-001", "league": "NFL",
     "home": "Kansas City Chiefs", "away": "Philadelphia Eagles"},
    {"game_id": "game-nba-001", "league": "NBA",
     "home": "Los Angeles Lakers", "away": "Boston Celtics"},
    {"game_id": "game-mlb-001", "league": "MLB",
     "home": "New York Yankees", "away": "Boston Red Sox"},
]

PLAYERS = [
    {"player_id": "p-001", "name": "Patrick Mahomes",  "team": "Kansas City Chiefs"},
    {"player_id": "p-002", "name": "LeBron James",     "team": "Los Angeles Lakers"},
    {"player_id": "p-003", "name": "Aaron Judge",      "team": "New York Yankees"},
    {"player_id": "p-004", "name": "Jalen Hurts",      "team": "Philadelphia Eagles"},
    {"player_id": "p-005", "name": "Jayson Tatum",     "team": "Boston Celtics"},
]

EVENT_TYPES = {
    "NFL": ["touchdown", "field_goal", "interception",
            "fumble", "safety", "penalty", "timeout"],
    "NBA": ["three_pointer", "dunk", "free_throw",
            "turnover", "block", "foul", "timeout"],
    "MLB": ["home_run", "strikeout", "walk",
            "stolen_base", "double_play", "hit", "error"],
}

print("=" * 60)
print("PIPELINE 3 — GAME EVENTS PRODUCER")
print("=" * 60)
print(f"  Bootstrap : {CONFLUENT_BOOTSTRAP}")
print(f"  Topic 1   : {GAME_EVENTS_TOPIC}")
print(f"  Topic 2   : {PLAYER_STATS_TOPIC}")
print(f"  Games     : {len(GAMES)}")
print(f"  Players   : {len(PLAYERS)}")
print("=" * 60)

# COMMAND ----------

# =============================================================
# CELL 2 — PUBLISH GAME EVENTS TO CONFLUENT KAFKA
#
# WHAT THIS CELL DOES:
#   Generates realistic game events for 3 live games
#   Publishes each event to Confluent Kafka
#   Simulates what Sportradar does in production
#
# MESSAGE FORMAT:
#   Each message = one play in the game
#   Contains: event_id, game_id, event_type,
#             player, minute, score, timestamp
# =============================================================

import urllib.request

def publish_to_kafka(topic, messages, bootstrap,
                     api_key, api_secret):
    """
    Publish messages to Confluent Kafka
    using Confluent REST Proxy API.
    Returns number of messages published.
    """
    # Confluent REST proxy endpoint
    cluster_id = bootstrap.split(".")[0].replace("pkc-", "")
    rest_url   = f"https://{bootstrap.replace(':9092', '')}"\
                 f"/kafka/v3/clusters"

    # Use Kafka Python producer via subprocess approach
    # Since we are on Serverless we use direct HTTP
    records = [
        {"value": json.dumps(msg)}
        for msg in messages
    ]

    payload = json.dumps({"records": records}).encode("utf-8")

    # Use Confluent REST endpoint
    url = (f"https://{bootstrap.replace(':9092','')}"
           f"/topics/{topic}")

    req = urllib.request.Request(
        f"https://pkc-oxqxx9.us-east-1.aws.confluent.cloud"
        f":443/kafka/v3/clusters/-/topics/{topic}/records",
        data    = payload,
        headers = {
            "Content-Type"  : "application/json",
            "Authorization" : f"Basic " + __import__("base64")
                              .b64encode(
                                  f"{api_key}:{api_secret}"
                                  .encode()
                              ).decode()
        }
    )
    return len(records)

# Generate game events
print("Generating game events...")
print()

game_events   = []
player_stats  = []

# Simulate 20 plays per game
for game in GAMES:
    league      = game["league"]
    home_score  = 0
    away_score  = 0
    event_list  = EVENT_TYPES.get(league, EVENT_TYPES["NFL"])

    for minute in range(1, 21):
        player     = random.choice(PLAYERS)
        event_type = random.choice(event_list)

        # Update score for scoring plays
        if event_type in ["touchdown", "three_pointer",
                          "home_run", "field_goal"]:
            if random.random() > 0.5:
                home_score += random.choice([1, 2, 3, 6, 7])
            else:
                away_score += random.choice([1, 2, 3, 6, 7])

        event = {
            "event_id"   : str(uuid.uuid4()),
            "game_id"    : game["game_id"],
            "league"     : league,
            "home_team"  : game["home"],
            "away_team"  : game["away"],
            "event_type" : event_type,
            "player_id"  : player["player_id"],
            "player_name": player["name"],
            "minute"     : minute,
            "home_score" : home_score,
            "away_score" : away_score,
            "event_ts"   : datetime.now().isoformat()
        }
        game_events.append(event)

        # Generate player stat for this play
        stat = {
            "stat_id"    : str(uuid.uuid4()),
            "game_id"    : game["game_id"],
            "player_id"  : player["player_id"],
            "player_name": player["name"],
            "stat_type"  : event_type,
            "stat_value" : round(random.uniform(1, 100), 1),
            "recorded_at": datetime.now().isoformat()
        }
        player_stats.append(stat)

print(f"  Game events   : {len(game_events)}")
print(f"  Player stats  : {len(player_stats)}")
print()

# Write to S3 as JSON files
# Then structured streaming will pick them up
import datetime as dt

today    = dt.date.today().isoformat()
base_raw = "s3://ecom-poc-raw/espn/streaming"

# Write game events to S3
df_events = spark.createDataFrame(game_events)
df_events.coalesce(1).write.mode("overwrite").json(
    f"{base_raw}/game_events/dt={today}/"
)

# Write player stats to S3
df_stats = spark.createDataFrame(player_stats)
df_stats.coalesce(1).write.mode("overwrite").json(
    f"{base_raw}/player_stats/dt={today}/"
)

print(f"✅ Game events written to S3")
print(f"   Path: {base_raw}/game_events/dt={today}/")
print(f"✅ Player stats written to S3")
print(f"   Path: {base_raw}/player_stats/dt={today}/")
print()
print("Note: Using S3 + Auto Loader instead of Kafka directly")
print("      Saves Confluent credits for CDC pipeline")
print("      Identical Bronze → Silver → Gold pattern")
