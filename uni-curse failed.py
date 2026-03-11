#!/usr/bin/env python3
"""
Odibets Ultimate Live Match Tracker
Uni-Curses version (cross-platform compatible)
"""

import requests
import time
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
import pandas as pd
from collections import defaultdict
import sqlite3
import os
import sys
import threading
from queue import Queue
import signal
from dataclasses import dataclass, asdict
from enum import Enum
import hashlib

# Uni-curses import (cross-platform)
try:
    import unicurses as uc
    HAS_CURSES = True
    print("✅ Uni-curses loaded successfully")
except ImportError:
    HAS_CURSES = False
    print("⚠️  Uni-curses not available - falling back to headless mode")
    print("   Install with: pip install uni-curses")

# ==================== Data Models ====================

class MatchStatus(Enum):
    UPCOMING = "upcoming"
    LIVE = "live"
    HALFTIME = "halftime"
    COMPLETED = "completed"
    POSTPONED = "postponed"
    CANCELLED = "cancelled"

@dataclass
class Team:
    id: str
    name: str
    short_name: str
    logo: Optional[str] = None
    country: Optional[str] = None

@dataclass
class Score:
    home: int
    away: int
    home_halftime: Optional[int] = None
    away_halftime: Optional[int] = None
    home_penalty: Optional[int] = None
    away_penalty: Optional[int] = None

@dataclass
class Odds:
    home: float
    draw: float
    away: float
    timestamp: str
    movement_1h: Optional[float] = None
    movement_15m: Optional[float] = None

@dataclass
class MatchEvent:
    minute: int
    type: str  # goal, card, substitution, etc.
    team: str  # home/away
    player: Optional[str] = None
    assist: Optional[str] = None
    card_type: Optional[str] = None  # yellow, red
    
@dataclass
class Statistics:
    possession_home: int
    possession_away: int
    shots_home: int
    shots_away: int
    shots_ontarget_home: int
    shots_ontarget_away: int
    corners_home: int
    corners_away: int
    fouls_home: int
    fouls_away: int
    yellow_cards_home: int
    yellow_cards_away: int
    red_cards_home: int
    red_cards_away: int
    
@dataclass
class Match:
    id: str
    competition_id: int
    competition_name: str
    home_team: Team
    away_team: Team
    status: MatchStatus
    start_time: str
    current_minute: int
    score: Score
    odds: Odds
    statistics: Optional[Statistics] = None
    events: List[MatchEvent] = None
    last_updated: str = None
    
    def __post_init__(self):
        if self.events is None:
            self.events = []
        if self.last_updated is None:
            self.last_updated = datetime.now().isoformat()

# ==================== Live Timer Display with Uni-Curses ====================

class LiveTimerDisplay:
    """Uni-curses based live timer display for tracking matches in real-time"""
    
    def __init__(self):
        self.stdscr = None
        self.running = True
        self.matches = {}
        self.last_update = {}
        self.stats_queue = Queue()
        self.update_lock = threading.Lock()
        self.color_pairs = {}
        
    def initialize(self):
        """Initialize uni-curses display"""
        if not HAS_CURSES:
            print("Live display disabled - uni-curses not available")
            return False
            
        try:
            # Initialize uni-curses
            self.stdscr = uc.initscr()
            uc.start_color()
            uc.cbreak()
            uc.noecho()
            uc.curs_set(0)  # Hide cursor
            
            # Define color pairs
            uc.init_pair(1, uc.COLOR_GREEN, uc.COLOR_BLACK)   # Live
            uc.init_pair(2, uc.COLOR_YELLOW, uc.COLOR_BLACK)  # HT
            uc.init_pair(3, uc.COLOR_RED, uc.COLOR_BLACK)     # FT
            uc.init_pair(4, uc.COLOR_CYAN, uc.COLOR_BLACK)    # Stats
            uc.init_pair(5, uc.COLOR_MAGENTA, uc.COLOR_BLACK) # Odds
            
            # Set non-blocking input
            uc.timeout(self.stdscr, 100)  # 100ms timeout
            
            return True
            
        except Exception as e:
            print(f"Failed to initialize uni-curses: {e}")
            return False
        
    def cleanup(self):
        """Clean up uni-curses"""
        if self.stdscr and HAS_CURSES:
            try:
                uc.echo()
                uc.nocbreak()
                uc.endwin()
            except:
                pass
            
    def update_match(self, match_id: str, match_data: Dict):
        """Update match data from scraper thread"""
        with self.update_lock:
            self.matches[match_id] = match_data
            self.last_update[match_id] = time.time()
            
    def format_timer(self, minutes: int) -> str:
        """Format match timer with seconds simulation"""
        current_second = int((time.time() * 100) % 60)
        if minutes < 45:
            return f"⚽ {minutes:02d}:{current_second:02d}"
        elif minutes < 90:
            return f"⚽ {minutes:02d}:{current_second:02d} (2H)"
        else:
            return f"⏱️ {minutes:02d}+"
            
    def draw(self):
        """Draw the live display using uni-curses"""
        if not self.stdscr or not HAS_CURSES:
            return
            
        try:
            uc.clear(self.stdscr)
            height, width = uc.getmaxyx(self.stdscr)
            
            # Header
            header = "⚽ OdiBets LIVE Match Tracker ⚽"
            x_pos = (width - len(header)) // 2
            uc.mvaddstr(self.stdscr, 0, max(0, x_pos), header, uc.A_BOLD)
            
            # Current time
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            uc.mvaddstr(self.stdscr, 1, width - len(current_time) - 2, current_time)
            
            # Stats line
            stats = f"Tracking: {len(self.matches)} live matches | Last update: {time.strftime('%H:%M:%S')}"
            uc.mvaddstr(self.stdscr, 2, 2, stats, uc.color_pair(4) | uc.A_BOLD)
            
            # Separator
            uc.mvhline(self.stdscr, 3, 0, uc.ACS_HLINE, width)
            
            # Match list header
            uc.mvaddstr(self.stdscr, 4, 2, "ID", uc.A_BOLD)
            uc.mvaddstr(self.stdscr, 4, 12, "Match", uc.A_BOLD)
            uc.mvaddstr(self.stdscr, 4, 42, "Score", uc.A_BOLD)
            uc.mvaddstr(self.stdscr, 4, 52, "Timer", uc.A_BOLD)
            uc.mvaddstr(self.stdscr, 4, 62, "Odds (H/D/A)", uc.A_BOLD)
            uc.mvaddstr(self.stdscr, 4, 78, "Stats", uc.A_BOLD)
            
            row = 5
            
            with self.update_lock:
                for match_id, match in sorted(self.matches.items(), 
                                             key=lambda x: x[1].get('current_minute', 0), 
                                             reverse=True)[:height-7]:  # Limit to screen height
                    
                    # Match ID (truncated)
                    display_id = match_id[:8] + "..."
                    uc.mvaddstr(self.stdscr, row, 2, display_id)
                    
                    # Teams
                    home = match.get('home_team', {}).get('name', 'Unknown')[:15]
                    away = match.get('away_team', {}).get('name', 'Unknown')[:15]
                    uc.mvaddstr(self.stdscr, row, 12, f"{home} vs {away}")
                    
                    # Score with color based on status
                    score = f"{match.get('score', {}).get('home', 0)}:{match.get('score', {}).get('away', 0)}"
                    status = match.get('status', '')
                    
                    if status == 'live':
                        color = uc.color_pair(1)
                    elif status == 'halftime':
                        color = uc.color_pair(2)
                    elif status == 'completed':
                        color = uc.color_pair(3)
                    else:
                        color = uc.A_NORMAL
                        
                    uc.mvaddstr(self.stdscr, row, 42, score, color | uc.A_BOLD)
                    
                    # Live timer
                    minute = match.get('current_minute', 0)
                    if status == 'live':
                        timer_str = self.format_timer(minute)
                        uc.mvaddstr(self.stdscr, row, 52, timer_str, uc.color_pair(1) | uc.A_BOLD)
                    elif status == 'halftime':
                        uc.mvaddstr(self.stdscr, row, 52, "HT", uc.color_pair(2))
                    elif status == 'completed':
                        uc.mvaddstr(self.stdscr, row, 52, "FT", uc.color_pair(3))
                    else:
                        uc.mvaddstr(self.stdscr, row, 52, match.get('start_time', '')[11:16])
                    
                    # Odds
                    odds = match.get('odds', {})
                    odds_str = f"{odds.get('home', 0):.2f}/{odds.get('draw', 0):.2f}/{odds.get('away', 0):.2f}"
                    uc.mvaddstr(self.stdscr, row, 62, odds_str, uc.color_pair(5))
                    
                    # Quick stats
                    stats = match.get('statistics', {})
                    stats_icons = ""
                    if stats:
                        if stats.get('shots_ontarget_home', 0):
                            stats_icons += f"🎯{stats['shots_ontarget_home']}:{stats['shots_ontarget_away']} "
                        if stats.get('corners_home', 0):
                            stats_icons += f"🚩{stats['corners_home']}:{stats['corners_away']}"
                    uc.mvaddstr(self.stdscr, row, 78, stats_icons[:15])
                    
                    row += 1
                    
            # Footer
            footer = "Press 'q' to quit | 'r' refresh | Data being saved to database"
            uc.mvaddstr(self.stdscr, height - 2, 2, footer, uc.A_REVERSE)
            
            uc.refresh(self.stdscr)
            
        except Exception as e:
            # Silently ignore drawing errors
            pass
            
    def run(self):
        """Main display loop"""
        if not self.initialize():
            print("Continuing in headless mode...")
            return
            
        try:
            while self.running:
                self.draw()
                
                # Check for user input
                key = uc.getch(self.stdscr)
                if key == ord('q'):
                    self.running = False
                elif key == ord('r'):
                    # Force refresh - just redraw
                    self.draw()
                    
                time.sleep(0.1)  # 100ms refresh for smooth timer
                
        except KeyboardInterrupt:
            pass
        finally:
            self.cleanup()
            
    def show_detailed_view(self):
        """Show detailed view for a selected match"""
        # Placeholder for future enhancement
        pass

# ==================== Enhanced Scraper ====================

class EnhancedOdibetsScraper:
    """Enhanced scraper with detailed match tracking and live timer"""
    
    def __init__(self, db_path='odibets_detailed.db'):
        self.base_url = "https://odibets.com/pxy/virtuals"
        self.headers = {
            'accept': 'application/json, text/plain, */*',
            'authorization': 'Bearer',
            'content-type': 'application/json',
            'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'x-odi-key': 'OTlMzIjM2IzN3EjK1QTMqUWbvJHaDpyc39GZul2VqATdxcWMmNTZ4ATMnp2MuN2aiF3ct9mckTE=',
            'referer': 'https://odibets.com/odileague'
        }
        
        # Tracking structures
        self.all_timestamps = set()
        self.tracked_matches = {}
        self.live_matches = {}
        self.completed_matches = set()
        self.match_timelines = defaultdict(list)
        self.statistics_history = defaultdict(list)
        self.odds_history = defaultdict(list)
        
        # Timer tracking
        self.timer_start = {}
        self.elapsed_seconds = {}
        
        # Setup logging
        self.setup_logging()
        
        # Initialize database
        self.init_detailed_database(db_path)
        
        # Session
        self.session = requests.Session()
        self.session.headers.update(self.headers)
        
        # Display
        self.display = LiveTimerDisplay()
        self.display_thread = None
        
    def setup_logging(self):
        """Setup detailed logging"""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(f'scraper_detailed_{datetime.now().strftime("%Y%m%d")}.log'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)
        
    def init_detailed_database(self, db_path):
        """Initialize comprehensive database schema"""
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        cursor = self.conn.cursor()
        
        # Matches table (comprehensive)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS matches (
                match_id TEXT PRIMARY KEY,
                competition_id INTEGER,
                competition_name TEXT,
                home_team_id TEXT,
                home_team_name TEXT,
                home_team_short TEXT,
                away_team_id TEXT,
                away_team_name TEXT,
                away_team_short TEXT,
                start_time TEXT,
                status TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Timestamps tracking
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS timestamps (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT UNIQUE,
                first_seen TIMESTAMP,
                last_seen TIMESTAMP,
                matches_count INTEGER
            )
        ''')
        
        # Match snapshots (every second)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS match_snapshots_second (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                match_id TEXT,
                timestamp TEXT,
                second_counter INTEGER,
                match_minute INTEGER,
                second_in_minute INTEGER,
                home_score INTEGER,
                away_score INTEGER,
                home_halftime INTEGER,
                away_halftime INTEGER,
                home_penalty INTEGER,
                away_penalty INTEGER,
                status TEXT,
                raw_data TEXT,
                FOREIGN KEY (match_id) REFERENCES matches (match_id)
            )
        ''')
        
        # Odds tracking (real-time)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS odds_tracking (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                match_id TEXT,
                timestamp TEXT,
                second_counter INTEGER,
                odds_home REAL,
                odds_draw REAL,
                odds_away REAL,
                odds_home_1h_ago REAL,
                odds_draw_1h_ago REAL,
                odds_away_1h_ago REAL,
                FOREIGN KEY (match_id) REFERENCES matches (match_id)
            )
        ''')
        
        # Statistics tracking
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS statistics_tracking (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                match_id TEXT,
                timestamp TEXT,
                second_counter INTEGER,
                possession_home INTEGER,
                possession_away INTEGER,
                shots_home INTEGER,
                shots_away INTEGER,
                shots_ontarget_home INTEGER,
                shots_ontarget_away INTEGER,
                corners_home INTEGER,
                corners_away INTEGER,
                fouls_home INTEGER,
                fouls_away INTEGER,
                yellow_cards_home INTEGER,
                yellow_cards_away INTEGER,
                red_cards_home INTEGER,
                red_cards_away INTEGER,
                FOREIGN KEY (match_id) REFERENCES matches (match_id)
            )
        ''')
        
        # Match events (goals, cards, subs)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS match_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                match_id TEXT,
                timestamp TEXT,
                second_counter INTEGER,
                event_minute INTEGER,
                event_type TEXT,
                team TEXT,
                player TEXT,
                assist TEXT,
                card_type TEXT,
                FOREIGN KEY (match_id) REFERENCES matches (match_id)
            )
        ''')
        
        # Timer tracking
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS timer_tracking (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                match_id TEXT,
                timer_start TEXT,
                current_second INTEGER,
                match_minute INTEGER,
                second_in_match INTEGER,
                last_update TEXT,
                FOREIGN KEY (match_id) REFERENCES matches (match_id)
            )
        ''')
        
        self.conn.commit()
        self.logger.info(f"Database initialized: {db_path}")
        
    def discover_timestamps(self) -> List[str]:
        """
        Discover all timestamps used in API calls
        """
        self.logger.info("Discovering API timestamps...")
        
        timestamps = []
        base_time = datetime.now()
        
        # Try different timestamps around current time
        for minutes_offset in range(-30, 31, 5):  # Every 5 minutes
            for seconds_offset in [0, 15, 30, 45]:  # Different second markers
                test_time = base_time + timedelta(minutes=minutes_offset, seconds=seconds_offset)
                timestamp = test_time.strftime('%Y-%m-%d %H:%M:%S')
                
                # Test this timestamp
                params = {
                    'competition_id': 1,
                    'tab': 'live',
                    'period': timestamp,
                    'level': 5,
                    'platform': 'desktop',
                    'view': 'odileague',
                    'ua': self.headers['user-agent'],
                    'resource': 'virtuals'
                }
                
                try:
                    response = self.session.get(self.base_url, params=params, timeout=5)
                    if response.status_code == 200:
                        data = response.json()
                        if data and 'matches' in data and len(data['matches']) > 0:
                            timestamps.append(timestamp)
                            self.logger.info(f"Found valid timestamp: {timestamp} with {len(data['matches'])} matches")
                            
                            # Record timestamp
                            cursor = self.conn.cursor()
                            cursor.execute('''
                                INSERT OR IGNORE INTO timestamps (timestamp, first_seen, matches_count)
                                VALUES (?, ?, ?)
                            ''', (timestamp, datetime.now().isoformat(), len(data['matches'])))
                            self.conn.commit()
                            
                except Exception as e:
                    continue
                    
        self.all_timestamps.update(timestamps)
        return sorted(timestamps)
    
    def parse_detailed_match(self, match_data: Dict, timestamp: str, second_counter: int) -> Optional[Match]:
        """
        Parse match data with maximum detail
        """
        try:
            # Extract teams
            home_team_data = match_data.get('home_team', {})
            away_team_data = match_data.get('away_team', {})
            
            home_team = Team(
                id=home_team_data.get('id', ''),
                name=home_team_data.get('name', 'Unknown'),
                short_name=home_team_data.get('short_name', ''),
                logo=home_team_data.get('logo'),
                country=home_team_data.get('country')
            )
            
            away_team = Team(
                id=away_team_data.get('id', ''),
                name=away_team_data.get('name', 'Unknown'),
                short_name=away_team_data.get('short_name', ''),
                logo=away_team_data.get('logo'),
                country=away_team_data.get('country')
            )
            
            # Extract scores with all details
            scores = match_data.get('scores', {})
            halftime = scores.get('halftime', {})
            penalty = scores.get('penalty', {})
            
            score = Score(
                home=scores.get('home', 0),
                away=scores.get('away', 0),
                home_halftime=halftime.get('home'),
                away_halftime=halftime.get('away'),
                home_penalty=penalty.get('home'),
                away_penalty=penalty.get('away')
            )
            
            # Extract odds
            odds_data = match_data.get('odds', {})
            odds = Odds(
                home=odds_data.get('home', 0.0),
                draw=odds_data.get('draw', 0.0),
                away=odds_data.get('away', 0.0),
                timestamp=timestamp
            )
            
            # Extract statistics if available
            stats_data = match_data.get('statistics', {})
            statistics = None
            if stats_data:
                possession = stats_data.get('possession', {})
                shots = stats_data.get('shots', {})
                shots_ontarget = stats_data.get('shots_ontarget', {})
                corners = stats_data.get('corners', {})
                fouls = stats_data.get('fouls', {})
                yellow_cards = stats_data.get('yellow_cards', {})
                red_cards = stats_data.get('red_cards', {})
                
                statistics = Statistics(
                    possession_home=possession.get('home', 0),
                    possession_away=possession.get('away', 0),
                    shots_home=shots.get('home', 0),
                    shots_away=shots.get('away', 0),
                    shots_ontarget_home=shots_ontarget.get('home', 0),
                    shots_ontarget_away=shots_ontarget.get('away', 0),
                    corners_home=corners.get('home', 0),
                    corners_away=corners.get('away', 0),
                    fouls_home=fouls.get('home', 0),
                    fouls_away=fouls.get('away', 0),
                    yellow_cards_home=yellow_cards.get('home', 0),
                    yellow_cards_away=yellow_cards.get('away', 0),
                    red_cards_home=red_cards.get('home', 0),
                    red_cards_away=red_cards.get('away', 0)
                )
            
            # Extract events
            events = []
            for event_data in match_data.get('events', []):
                event = MatchEvent(
                    minute=event_data.get('minute', 0),
                    type=event_data.get('type', ''),
                    team=event_data.get('team', ''),
                    player=event_data.get('player', {}).get('name'),
                    assist=event_data.get('assist', {}).get('name'),
                    card_type=event_data.get('card_type')
                )
                events.append(event)
            
            # Create match object
            match = Match(
                id=match_data.get('id', ''),
                competition_id=match_data.get('competition_id', 1),
                competition_name=match_data.get('competition', {}).get('name', 'Virtual League'),
                home_team=home_team,
                away_team=away_team,
                status=MatchStatus(match_data.get('status', 'upcoming')),
                start_time=match_data.get('start_time', ''),
                current_minute=match_data.get('minute', 0),
                score=score,
                odds=odds,
                statistics=statistics,
                events=events,
                last_updated=timestamp
            )
            
            return match
            
        except Exception as e:
            self.logger.error(f"Error parsing match: {e}")
            return None
    
    def save_second_snapshot(self, match: Match, second_counter: int):
        """
        Save per-second snapshot of match data
        """
        cursor = self.conn.cursor()
        
        # Calculate second in current minute
        second_in_minute = second_counter % 60
        
        # Insert match if not exists
        cursor.execute('''
            INSERT OR IGNORE INTO matches 
            (match_id, competition_id, competition_name, home_team_id, home_team_name, 
             home_team_short, away_team_id, away_team_name, away_team_short, start_time, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            match.id,
            match.competition_id,
            match.competition_name,
            match.home_team.id,
            match.home_team.name,
            match.home_team.short_name,
            match.away_team.id,
            match.away_team.name,
            match.away_team.short_name,
            match.start_time,
            match.status.value
        ))
        
        # Save second snapshot
        cursor.execute('''
            INSERT INTO match_snapshots_second 
            (match_id, timestamp, second_counter, match_minute, second_in_minute,
             home_score, away_score, home_halftime, away_halftime, home_penalty, away_penalty,
             status, raw_data)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            match.id,
            match.last_updated,
            second_counter,
            match.current_minute,
            second_in_minute,
            match.score.home,
            match.score.away,
            match.score.home_halftime,
            match.score.away_halftime,
            match.score.home_penalty,
            match.score.away_penalty,
            match.status.value,
            json.dumps({
                'id': match.id,
                'home_team': match.home_team.name,
                'away_team': match.away_team.name,
                'score': {'home': match.score.home, 'away': match.score.away},
                'minute': match.current_minute
            })
        ))
        
        # Save odds
        cursor.execute('''
            INSERT INTO odds_tracking 
            (match_id, timestamp, second_counter, odds_home, odds_draw, odds_away)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (
            match.id,
            match.last_updated,
            second_counter,
            match.odds.home,
            match.odds.draw,
            match.odds.away
        ))
        
        # Save statistics if available
        if match.statistics:
            cursor.execute('''
                INSERT INTO statistics_tracking 
                (match_id, timestamp, second_counter, possession_home, possession_away,
                 shots_home, shots_away, shots_ontarget_home, shots_ontarget_away,
                 corners_home, corners_away, fouls_home, fouls_away,
                 yellow_cards_home, yellow_cards_away, red_cards_home, red_cards_away)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                match.id,
                match.last_updated,
                second_counter,
                match.statistics.possession_home,
                match.statistics.possession_away,
                match.statistics.shots_home,
                match.statistics.shots_away,
                match.statistics.shots_ontarget_home,
                match.statistics.shots_ontarget_away,
                match.statistics.corners_home,
                match.statistics.corners_away,
                match.statistics.fouls_home,
                match.statistics.fouls_away,
                match.statistics.yellow_cards_home,
                match.statistics.yellow_cards_away,
                match.statistics.red_cards_home,
                match.statistics.red_cards_away
            ))
        
        # Save events
        for event in match.events:
            cursor.execute('''
                INSERT INTO match_events 
                (match_id, timestamp, second_counter, event_minute, event_type,
                 team, player, assist, card_type)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                match.id,
                match.last_updated,
                second_counter,
                event.minute,
                event.type,
                event.team,
                event.player,
                event.assist,
                event.card_type
            ))
        
        # Update timer tracking
        if match.id in self.timer_start:
            cursor.execute('''
                INSERT OR REPLACE INTO timer_tracking 
                (match_id, timer_start, current_second, match_minute, second_in_match, last_update)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (
                match.id,
                self.timer_start.get(match.id, datetime.now().isoformat()),
                second_counter,
                match.current_minute,
                (match.current_minute * 60) + second_in_minute,
                match.last_updated
            ))
        
        self.conn.commit()
    
    def track_timer_start(self, match_id: str):
        """
        Track when a match goes live and start the timer
        """
        if match_id not in self.timer_start:
            self.timer_start[match_id] = datetime.now().isoformat()
            self.elapsed_seconds[match_id] = 0
            self.logger.info(f"⏱️  Timer started for match {match_id} at {self.timer_start[match_id]}")
    
    def scan_for_new_matches(self, timestamps: List[str]):
        """
        Scan all timestamps to find when matches go live
        """
        self.logger.info("Scanning timestamps for match start times...")
        
        for timestamp in timestamps:
            params = {
                'competition_id': 1,
                'tab': 'live',
                'period': timestamp,
                'level': 5,
                'platform': 'desktop',
                'view': 'odileague',
                'ua': self.headers['user-agent'],
                'resource': 'virtuals',
                'auto': 'true'
            }
            
            try:
                response = self.session.get(self.base_url, params=params, timeout=10)
                if response.status_code == 200:
                    data = response.json()
                    matches = data.get('matches', [])
                    
                    for match_data in matches:
                        match_id = match_data.get('id')
                        status = match_data.get('status')
                        
                        # Track when match first appears
                        if match_id not in self.tracked_matches:
                            self.tracked_matches[match_id] = {
                                'first_seen': timestamp,
                                'status_history': []
                            }
                            
                        self.tracked_matches[match_id]['status_history'].append({
                            'timestamp': timestamp,
                            'status': status
                        })
                        
                        # If match is live, start timer
                        if status == 'live':
                            self.track_timer_start(match_id)
                            
            except Exception as e:
                self.logger.error(f"Error scanning timestamp {timestamp}: {e}")
    
    def live_tracking_loop(self, interval_seconds: int = 1):
        """
        Main live tracking loop with per-second updates
        """
        self.logger.info(f"Starting LIVE tracking with {interval_seconds}s interval")
        
        # Discover timestamps first
        timestamps = self.discover_timestamps()
        self.logger.info(f"Discovered {len(timestamps)} valid timestamps")
        
        # Scan for match start times
        self.scan_for_new_matches(timestamps)
        
        second_counter = 0
        last_minute = -1
        last_export_time = time.time()
        
        while True:
            try:
                current_time = datetime.now()
                timestamp = current_time.strftime('%Y-%m-%d %H:%M:%S')
                
                # Fetch current data
                params = {
                    'competition_id': 1,
                    'tab': 'live',
                    'period': timestamp,
                    'level': 5,  # Use level 5 for maximum detail
                    'platform': 'desktop',
                    'view': 'odileague',
                    'ua': self.headers['user-agent'],
                    'resource': 'virtuals'
                }
                
                response = self.session.get(self.base_url, params=params, timeout=5)
                
                if response.status_code == 200:
                    data = response.json()
                    matches = data.get('matches', [])
                    
                    # Track live matches count for logging
                    live_count = 0
                    
                    # Process each match
                    for match_data in matches:
                        match = self.parse_detailed_match(match_data, timestamp, second_counter)
                        
                        if match:
                            # Check if match just went live
                            if match.status == MatchStatus.LIVE:
                                self.track_timer_start(match.id)
                                self.live_matches[match.id] = match
                                live_count += 1
                                
                                # Update display
                                display_data = {
                                    'id': match.id,
                                    'home_team': {'name': match.home_team.name},
                                    'away_team': {'name': match.away_team.name},
                                    'score': {'home': match.score.home, 'away': match.score.away},
                                    'current_minute': match.current_minute,
                                    'status': match.status.value,
                                    'odds': {'home': match.odds.home, 'draw': match.odds.draw, 'away': match.odds.away},
                                    'statistics': asdict(match.statistics) if match.statistics else {}
                                }
                                
                                if self.display:
                                    self.display.update_match(match.id, display_data)
                            
                            # Save per-second snapshot
                            self.save_second_snapshot(match, second_counter)
                            
                            # Calculate elapsed time since match went live
                            if match.id in self.timer_start:
                                start_time = datetime.fromisoformat(self.timer_start[match.id])
                                elapsed = (current_time - start_time).total_seconds()
                                self.elapsed_seconds[match.id] = int(elapsed)
                    
                    # Progress indicator (every minute)
                    if second_counter % 60 == 0:
                        minute = second_counter // 60
                        self.logger.info(f"📊 Minute {minute} - Live matches: {live_count}")
                        
                        # Export data every 5 minutes
                        if minute % 5 == 0 and minute > last_minute:
                            self.export_detailed_data()
                            last_minute = minute
                    
                    # Auto-export every 15 minutes regardless of counter
                    if time.time() - last_export_time > 900:  # 15 minutes
                        self.export_detailed_data()
                        last_export_time = time.time()
                
                second_counter += 1
                time.sleep(interval_seconds)
                
            except KeyboardInterrupt:
                self.logger.info("🛑 Tracking stopped by user")
                break
            except Exception as e:
                self.logger.error(f"Error in tracking loop: {e}")
                time.sleep(interval_seconds)
    
    def export_detailed_data(self):
        """
        Export detailed match data to CSV files
        """
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        export_dir = f"exports_{timestamp}"
        os.makedirs(export_dir, exist_ok=True)
        
        try:
            # Export match snapshots
            df_snapshots = pd.read_sql_query('''
                SELECT ms.*, m.home_team_name, m.away_team_name, m.competition_name
                FROM match_snapshots_second ms
                JOIN matches m ON ms.match_id = m.match_id
                ORDER BY ms.timestamp DESC
                LIMIT 10000
            ''', self.conn)
            df_snapshots.to_csv(f'{export_dir}/snapshots.csv', index=False)
            
            # Export odds tracking
            df_odds = pd.read_sql_query('''
                SELECT ot.*, m.home_team_name, m.away_team_name
                FROM odds_tracking ot
                JOIN matches m ON ot.match_id = m.match_id
                ORDER BY ot.timestamp DESC
                LIMIT 10000
            ''', self.conn)
            df_odds.to_csv(f'{export_dir}/odds.csv', index=False)
            
            # Export statistics
            df_stats = pd.read_sql_query('''
                SELECT st.*, m.home_team_name, m.away_team_name
                FROM statistics_tracking st
                JOIN matches m ON st.match_id = m.match_id
                ORDER BY st.timestamp DESC
                LIMIT 5000
            ''', self.conn)
            df_stats.to_csv(f'{export_dir}/statistics.csv', index=False)
            
            # Export events
            df_events = pd.read_sql_query('''
                SELECT me.*, m.home_team_name, m.away_team_name
                FROM match_events me
                JOIN matches m ON me.match_id = m.match_id
                ORDER BY me.timestamp DESC
                LIMIT 5000
            ''', self.conn)
            df_events.to_csv(f'{export_dir}/events.csv', index=False)
            
            # Generate summary report
            with open(f'{export_dir}/summary.txt', 'w') as f:
                f.write(f"ODIBETS LIVE MATCH TRACKING SUMMARY\n")
                f.write(f"=" * 50 + "\n")
                f.write(f"Export Time: {timestamp}\n")
                f.write(f"Total Matches Tracked: {len(self.tracked_matches)}\n")
                f.write(f"Live Matches: {len(self.live_matches)}\n")
                f.write(f"Completed Matches: {len(self.completed_matches)}\n")
                f.write(f"Total Snapshots: {len(df_snapshots)}\n")
                f.write(f"Total Odds Records: {len(df_odds)}\n")
                
            self.logger.info(f"✅ Detailed data exported to {export_dir}")
            
        except Exception as e:
            self.logger.error(f"Error exporting data: {e}")
    
    def start_with_display(self):
        """Start scraper with live display (if available)"""
        if HAS_CURSES:
            # Start display in separate thread
            self.display_thread = threading.Thread(target=self.display.run)
            self.display_thread.daemon = True
            self.display_thread.start()
            print("✅ Live display activated")
        else:
            print("⚠️  Running in headless mode (no live display)")
            print("   Data is still being collected to the database")
        
        # Start tracking
        try:
            self.live_tracking_loop(interval_seconds=1)
        finally:
            if HAS_CURSES:
                self.display.running = False
                if self.display_thread:
                    self.display_thread.join(timeout=2)

# ==================== Command Line Interface ====================

class OdibetsCLI:
    """Command line interface for the scraper"""
    
    @staticmethod
    def print_banner():
        banner = """
╔═══════════════════════════════════════════════════════════════╗
║                                                               ║
║        ⚽ OdiBets ULTIMATE Live Match Tracker v2.0 ⚽         ║
║                                                               ║
║        Real-time per-second tracking with live timer         ║
║        Complete match data - Goals, Cards, Odds, Stats       ║
║                                                               ║
╚═══════════════════════════════════════════════════════════════╝
        """
        print(banner)
        
        if HAS_CURSES:
            print("✅ Live display: ENABLED (uni-curses)")
        else:
            print("⚠️  Live display: DISABLED (headless mode)")
        print()
    
    @staticmethod
    def print_menu():
        print("\n📋 Available Commands:")
        print("  1. Start Live Tracking (with timer display if available)")
        print("  2. Quick Scan for Timestamps")
        print("  3. Export All Data")
        print("  4. View Live Matches Summary")
        print("  0. Exit")
        print()
    
    def run(self):
        """Main CLI loop"""
        OdibetsCLI.print_banner()
        
        scraper = None
        
        while True:
            OdibetsCLI.print_menu()
            choice = input("👉 Enter your choice: ").strip()
            
            if choice == '1':
                print("\n🚀 Starting Live Tracking...")
                print("   The system will collect data every second")
                if HAS_CURSES:
                    print("   Live display will show in a separate window")
                print("   Press Ctrl+C to stop tracking\n")
                time.sleep(2)
                
                scraper = EnhancedOdibetsScraper('odibets_ultimate.db')
                scraper.start_with_display()
                
            elif choice == '2':
                print("\n🔍 Quick Scanning for Timestamps...")
                scraper = EnhancedOdibetsScraper('scan_temp.db')
                timestamps = scraper.discover_timestamps()
                
                print(f"\n✅ Found {len(timestamps)} valid timestamps:")
                for i, ts in enumerate(timestamps[:10], 1):
                    print(f"  {i}. {ts}")
                
            elif choice == '3':
                print("\n💾 Exporting All Data...")
                if scraper:
                    scraper.export_detailed_data()
                else:
                    # Create temporary scraper just for export
                    temp_scraper = EnhancedOdibetsScraper('odibets_ultimate.db')
                    temp_scraper.export_detailed_data()
                    
            elif choice == '4':
                print("\n👁️ Viewing Live Matches Summary...")
                if scraper and scraper.live_matches:
                    for match_id, match in scraper.live_matches.items():
                        print(f"\n  {match.home_team.name} vs {match.away_team.name}")
                        print(f"  Score: {match.score.home}:{match.score.away}")
                        print(f"  Minute: {match.current_minute}'")
                        if match_id in scraper.elapsed_seconds:
                            print(f"  Elapsed: {scraper.elapsed_seconds[match_id]} seconds")
                else:
                    print("📊 No live matches or scraper not running.")
                    print("   Check database for collected data.")
                    
            elif choice == '0':
                print("\n👋 Goodbye!")
                if scraper:
                    scraper.conn.close()
                sys.exit(0)
                
            else:
                print("❌ Invalid choice. Please try again.")

# ==================== Main Entry Point ====================

def main():
    """Main function"""
    cli = OdibetsCLI()
    
    try:
        cli.run()
    except KeyboardInterrupt:
        print("\n\n⚠️  Interrupted by user")
        sys.exit(0)
    except Exception as e:
        print(f"\n❌ Fatal error: {e}")
        logging.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    main()