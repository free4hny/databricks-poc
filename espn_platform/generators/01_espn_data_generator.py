# Databricks notebook source
# MAGIC %pip install faker psycopg2-binary
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import datetime

CONFIG = {
    # S3 buckets
    "raw_bucket":       "s3://ecom-poc-raw",
    "lakehouse_bucket": "s3://ecom-poc-lakehouse",

    # ESPN data volumes
    "num_users":        1000,
    "num_sports":       5,
    "num_leagues":      10,
    "num_teams":        50,
    "num_players":      500,
    "num_games":        100,
    "num_game_events":  5000,
    "num_player_stats": 3000,
    "num_bets":         2000,
    "num_odds":         1000,
    "num_streams":      8000,

    # Snapshot date
    "snapshot_date": datetime.date.today().isoformat()
}

print("✅ Config loaded")
for k, v in CONFIG.items():
    print(f"   {k:25s} : {v}")

# COMMAND ----------

from faker import Faker
import random
import uuid
from datetime import datetime, timedelta

fake = Faker()
random.seed(42)

# ── Sports ───────────────────────────────────
sports_data = [
    {"sport_id": "sport-001", "name": "Football",   "slug": "nfl"},
    {"sport_id": "sport-002", "name": "Basketball", "slug": "nba"},
    {"sport_id": "sport-003", "name": "Baseball",   "slug": "mlb"},
    {"sport_id": "sport-004", "name": "Hockey",     "slug": "nhl"},
    {"sport_id": "sport-005", "name": "Soccer",     "slug": "mls"},
]

# ── Leagues ──────────────────────────────────
leagues_data = [
    {"league_id": "league-001", "sport_id": "sport-001", "name": "NFL",         "country": "US", "season": "2025-2026"},
    {"league_id": "league-002", "sport_id": "sport-002", "name": "NBA",         "country": "US", "season": "2025-2026"},
    {"league_id": "league-003", "sport_id": "sport-003", "name": "MLB",         "country": "US", "season": "2025-2026"},
    {"league_id": "league-004", "sport_id": "sport-004", "name": "NHL",         "country": "US", "season": "2025-2026"},
    {"league_id": "league-005", "sport_id": "sport-005", "name": "MLS",         "country": "US", "season": "2025-2026"},
    {"league_id": "league-006", "sport_id": "sport-005", "name": "EPL",         "country": "GB", "season": "2025-2026"},
    {"league_id": "league-007", "sport_id": "sport-005", "name": "La Liga",     "country": "ES", "season": "2025-2026"},
    {"league_id": "league-008", "sport_id": "sport-005", "name": "Bundesliga",  "country": "DE", "season": "2025-2026"},
    {"league_id": "league-009", "sport_id": "sport-002", "name": "WNBA",        "country": "US", "season": "2025-2026"},
    {"league_id": "league-010", "sport_id": "sport-003", "name": "Minor League","country": "US", "season": "2025-2026"},
]

# ── Teams ────────────────────────────────────
nfl_teams = [
    ("Dallas Cowboys",      "Dallas",       "AT&T Stadium"),
    ("New England Patriots","Boston",       "Gillette Stadium"),
    ("Kansas City Chiefs",  "Kansas City",  "Arrowhead Stadium"),
    ("San Francisco 49ers", "San Francisco","Levi's Stadium"),
    ("Green Bay Packers",   "Green Bay",    "Lambeau Field"),
    ("Buffalo Bills",       "Buffalo",      "Highmark Stadium"),
    ("Philadelphia Eagles", "Philadelphia", "Lincoln Financial Field"),
    ("Miami Dolphins",      "Miami",        "Hard Rock Stadium"),
    ("Chicago Bears",       "Chicago",      "Soldier Field"),
    ("Los Angeles Rams",    "Los Angeles",  "SoFi Stadium"),
]

nba_teams = [
    ("Los Angeles Lakers",  "Los Angeles",  "Crypto.com Arena"),
    ("Boston Celtics",      "Boston",       "TD Garden"),
    ("Golden State Warriors","San Francisco","Chase Center"),
    ("Chicago Bulls",       "Chicago",      "United Center"),
    ("Miami Heat",          "Miami",        "Kaseya Center"),
]

teams_data = []
for name, city, stadium in nfl_teams:
    teams_data.append({
        "team_id":   str(uuid.uuid4()),
        "league_id": "league-001",
        "name":      name,
        "city":      city,
        "stadium":   stadium
    })
for name, city, stadium in nba_teams:
    teams_data.append({
        "team_id":   str(uuid.uuid4()),
        "league_id": "league-002",
        "name":      name,
        "city":      city,
        "stadium":   stadium
    })

# fill remaining teams up to num_teams
while len(teams_data) < CONFIG["num_teams"]:
    league = random.choice(leagues_data)
    teams_data.append({
        "team_id":   str(uuid.uuid4()),
        "league_id": league["league_id"],
        "name":      fake.city() + " " + random.choice(["Eagles","Lions","Tigers","Bears","Wolves"]),
        "city":      fake.city(),
        "stadium":   fake.last_name() + " Arena"
    })

# ── Players ──────────────────────────────────
positions = {
    "league-001": ["QB","RB","WR","TE","OL","DL","LB","CB","S","K"],
    "league-002": ["PG","SG","SF","PF","C"],
    "default":    ["Forward","Midfielder","Defender","Goalkeeper"]
}

players_data = []
for _ in range(CONFIG["num_players"]):
    team = random.choice(teams_data)
    pos_list = positions.get(team["league_id"], positions["default"])
    players_data.append({
        "player_id":  str(uuid.uuid4()),
        "team_id":    team["team_id"],
        "full_name":  fake.name(),
        "position":   random.choice(pos_list),
        "jersey_no":  random.randint(1, 99),
        "nationality":fake.country_code(),
        "birth_date": fake.date_of_birth(minimum_age=18, maximum_age=40).isoformat()
    })

print(f"✅ Sports   : {len(sports_data)}")
print(f"✅ Leagues  : {len(leagues_data)}")
print(f"✅ Teams    : {len(teams_data)}")
print(f"✅ Players  : {len(players_data)}")

# COMMAND ----------

# ── Games ────────────────────────────────────
game_statuses = ["scheduled", "live", "finished", "postponed"]
today = datetime.today().strftime("%Y-%m-%d")
def random_game_time(date_str):
    # Games typically start at these hours
    game_hours = [13, 16, 19, 20, 21]  # 1pm, 4pm, 7pm, 8pm, 9pm
    hour   = random.choice(game_hours)
    minute = random.choice([0, 30])
    return f"{date_str}T{hour:02d}:{minute:02d}:00"

games_data = []
for _ in range(CONFIG["num_games"]):
    league    = random.choice(leagues_data)
    # pick two different teams from same league
    league_teams = [t for t in teams_data if t["league_id"] == league["league_id"]]
    if len(league_teams) < 2:
        continue
    home, away = random.sample(league_teams, 2)
    scheduled  = fake.date_time_between(start_date="-30d", end_date="+30d")
    status     = random.choice(game_statuses)
    games_data.append({
        "game_id":      str(uuid.uuid4()),
        "league_id":    league["league_id"],
        "home_team_id": home["team_id"],
        "away_team_id": away["team_id"],
        "venue":        home["stadium"],
        "scheduled_at": random_game_time(today),
        "status":       status,
        "home_score":   random.randint(0, 50) if status == "finished" else 0,
        "away_score":   random.randint(0, 50) if status == "finished" else 0,
    })

# ── Game events (live play by play) ──────────
event_types = [
    "goal", "touchdown", "three_pointer", "home_run",
    "yellow_card", "red_card", "penalty", "substitution",
    "timeout", "foul", "turnover", "interception"
]

game_events_data = []
for _ in range(CONFIG["num_game_events"]):
    game   = random.choice(games_data)
    player = random.choice(players_data)
    ts     = fake.date_time_between(start_date="-7d", end_date="now")
    game_events_data.append({
        "event_id":    str(uuid.uuid4()),
        "game_id":     game["game_id"],
        "event_type":  random.choice(event_types),
        "team_id":     game["home_team_id"],
        "player_id":   player["player_id"],
        "minute":      random.randint(1, 90),
        "description": f"{player['full_name']} - {random.choice(event_types)}",
        "event_ts":    ts.isoformat()
    })

# ── Player stats (per game) ───────────────────
stat_types = [
    "points", "assists", "rebounds", "yards_rushed",
    "yards_passing", "touchdowns", "saves", "goals",
    "tackles", "interceptions", "hits", "strikeouts"
]

player_stats_data = []
for _ in range(CONFIG["num_player_stats"]):
    game   = random.choice(games_data)
    player = random.choice(players_data)
    ts     = fake.date_time_between(start_date="-7d", end_date="now")
    player_stats_data.append({
        "stat_id":     str(uuid.uuid4()),
        "game_id":     game["game_id"],
        "player_id":   player["player_id"],
        "stat_type":   random.choice(stat_types),
        "stat_value":  round(random.uniform(0, 100), 1),
        "recorded_at": ts.isoformat()
    })

print(f"✅ Games        : {len(games_data)}")
print(f"✅ Game events  : {len(game_events_data)}")
print(f"✅ Player stats : {len(player_stats_data)}")

# COMMAND ----------

# ── Users ────────────────────────────────────
countries = ["US", "GB", "CA", "AU", "DE", "FR", "IN", "BR", "JP", "MX"]
tiers      = ["free", "espn_plus", "espn_premium"]

users_data = []
for _ in range(CONFIG["num_users"]):
    created = fake.date_time_between(start_date="-2y", end_date="-1d")
    users_data.append({
        "user_id":           str(uuid.uuid4()),
        "email":             fake.email(),
        "full_name":         fake.name(),
        "country":           random.choice(countries),
        "subscription_tier": random.choice(tiers),
        "kyc_verified":      random.choice([True, False]),
        "created_at":        created.isoformat(),
        "updated_at":        datetime.now().isoformat()
    })

# ── Bets ─────────────────────────────────────
market_types  = ["moneyline", "spread", "over_under",
                 "player_props", "live_betting"]
bet_statuses  = ["pending", "won", "lost", "void", "cashed_out"]

bets_data = []
for _ in range(CONFIG["num_bets"]):
    user   = random.choice(users_data)
    game   = random.choice(games_data)
    odds   = round(random.uniform(1.20, 5.00), 2)
    stake  = round(random.uniform(5.00, 500.00), 2)
    placed = fake.date_time_between(start_date="-30d", end_date="now")
    status = random.choice(bet_statuses)
    bets_data.append({
        "bet_id":           str(uuid.uuid4()),
        "user_id":          user["user_id"],
        "game_id":          game["game_id"],
        "market_type":      random.choice(market_types),
        "odds":             odds,
        "stake":            stake,
        "potential_payout": round(odds * stake, 2),
        "status":           status,
        "placed_at":        placed.isoformat(),
        "settled_at":       datetime.now().isoformat() if status in ["won","lost","void"] else None
    })

# ── Betting odds ──────────────────────────────
odds_data = []
for _ in range(CONFIG["num_odds"]):
    game    = random.choice(games_data)
    updated = fake.date_time_between(start_date="-7d", end_date="now")
    odds_data.append({
        "odds_id":     str(uuid.uuid4()),
        "game_id":     game["game_id"],
        "market_type": random.choice(market_types),
        "home_odds":   round(random.uniform(1.20, 4.00), 2),
        "away_odds":   round(random.uniform(1.20, 4.00), 2),
        "draw_odds":   round(random.uniform(2.50, 6.00), 2),
        "provider":    random.choice(["draftkings","fanduel","betmgm","caesars"]),
        "updated_at":  updated.isoformat()
    })

# ── Stream events ─────────────────────────────
stream_actions  = ["play", "pause", "buffer", "quality_change",
                   "seek", "fullscreen", "cast", "close"]
devices         = ["mobile", "desktop", "tablet", "tv", "console"]
qualities       = ["360p", "480p", "720p", "1080p", "4K"]

stream_events_data = []
for _ in range(CONFIG["num_streams"]):
    user   = random.choice(users_data)
    game   = random.choice(games_data)
    ts     = fake.date_time_between(start_date="-7d", end_date="now")
    stream_events_data.append({
        "event_id":    str(uuid.uuid4()),
        "user_id":     user["user_id"],
        "game_id":     game["game_id"],
        "action":      random.choice(stream_actions),
        "device_type": random.choice(devices),
        "quality":     random.choice(qualities),
        "latency_ms":  random.randint(50, 2000),
        "event_ts":    ts.isoformat()
    })

print(f"✅ Users         : {len(users_data)}")
print(f"✅ Bets          : {len(bets_data)}")
print(f"✅ Betting odds  : {len(odds_data)}")
print(f"✅ Stream events : {len(stream_events_data)}")

# COMMAND ----------

from pyspark.sql import Row

def save_delta(data, path, label):
    df = spark.createDataFrame([Row(**r) for r in data])
    df.write.format("delta").mode("overwrite").save(path)
    print(f"✅ {label:25s} → {df.count():>5} rows → {path}")

base = CONFIG["lakehouse_bucket"] + "/espn/bronze"

save_delta(sports_data,        f"{base}/sports/",        "sports")
save_delta(leagues_data,       f"{base}/leagues/",       "leagues")
save_delta(teams_data,         f"{base}/teams/",         "teams")
save_delta(players_data,       f"{base}/players/",       "players")
save_delta(games_data,         f"{base}/games/",         "games")
save_delta(game_events_data,   f"{base}/game_events/",   "game_events")
save_delta(player_stats_data,  f"{base}/player_stats/",  "player_stats")
save_delta(users_data,         f"{base}/users/",         "users")
save_delta(bets_data,          f"{base}/bets/",          "bets")
save_delta(odds_data,          f"{base}/betting_odds/",  "betting_odds")
save_delta(stream_events_data, f"{base}/stream_events/", "stream_events")

print("\n🎉 All ESPN Bronze tables written successfully!")

# COMMAND ----------

print("=" * 60)
print("ESPN BRONZE LAYER VERIFICATION")
print("=" * 60)

tables = [
    "sports", "leagues", "teams", "players",
    "games", "game_events", "player_stats",
    "users", "bets", "betting_odds", "stream_events"
]

base  = CONFIG["lakehouse_bucket"] + "/espn/bronze"
total = 0

for t in tables:
    df  = spark.read.format("delta").load(f"{base}/{t}/")
    cnt = df.count()
    total += cnt
    print(f"  ✅ {t:25s} {cnt:>6} rows")

print("=" * 60)
print(f"  TOTAL {'':20s} {total:>6} rows")
print("=" * 60)

# COMMAND ----------


