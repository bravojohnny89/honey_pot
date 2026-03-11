#!/usr/bin/env python3
"""
ODIBETS ENHANCED SCANNER v5.2 - SMART WORKER NAMING
Features:
- Each worker has a unique, descriptive name showing what they're processing
- Color-coded worker activities
- Real-time worker status display
"""

import requests
import json
import time
import sqlite3
from datetime import datetime, timedelta
from collections import deque
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue
from typing import List, Dict, Any, Optional, Set, Tuple
import os

# ============================================
# CONFIGURATION
# ============================================
BASE_URL = "https://odibets.com/pxy/virtuals"
HEADERS = {
    "accept": "application/json",
    "accept-language": "en-US,en;q=0.9",
    "authorization": "Bearer",
    "content-type": "application/json",
    "x-odi-key": "aWRM2IzMyIzN3EjK1QTMqUWbvJHaDpyc39GZul2VqYTZ1NWZxlDdtNWOz1GZsF2NpJzbwQXN0TA=",
    "referer": "https://odibets.com/odileague",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
}

# All available markets to scan
ALL_MARKETS = [
    {"id": "1X2", "name": "Match Winner"},
    {"id": "DC", "name": "Double Chance"},
    {"id": "GG", "name": "Both Teams to Score"},
    {"id": "TG15", "name": "Over/Under 1.5"},
    {"id": "TG25", "name": "Over/Under 2.5"},
    {"id": "TG35", "name": "Over/Under 3.5"},
    {"id": "CS", "name": "Correct Score"},
    {"id": "HS", "name": "Half-Time Result"},
    {"id": "H1X2", "name": "Half-Time Result (alt)"},
    {"id": "DR", "name": "Half-Time/Full-Time"},
    {"id": "FTS", "name": "First Team to Score"},
    {"id": "HX1", "name": "Handicap -1"},
    {"id": "HX2", "name": "Handicap -2"},
    {"id": "MG", "name": "Multi-Goals"},
    {"id": "TG", "name": "Total Goals"},
    {"id": "TGOE", "name": "Total Goals Odd/Even"},
    {"id": "1X2OU15", "name": "1X2 + Over/Under 1.5"},
    {"id": "1X2OU25", "name": "1X2 + Over/Under 2.5"},
    {"id": "T1G", "name": "Team 1 Goal/No Goal"},
    {"id": "T2G", "name": "Team 2 Goal/No Goal"},
    {"id": "TFG", "name": "Time of First Goal"}
]

# Scanning settings
MAX_WORKERS = 4
REQUEST_DELAY = 0.5
VALIDATION_DELAY = 0.3
COMPETITION_ID = "1"
VIEW = "odileague"
PLATFORM = "desktop"
LEVEL = "4"

# Timer settings
MIN_TIME_REMAINING = 30
TIMESTAMP_CHECK_INTERVAL = 5

# Mode settings
CONTINUOUS_SCAN_INTERVAL = 60
MAX_CONSECUTIVE_EMPTY_SCANS = 3

# ============================================
# ENHANCED: Worker Manager with Smart Naming
# ============================================
class SmartWorker:
    """Represents a single worker with a descriptive name"""
    
    def __init__(self, worker_id: int):
        self.worker_id = worker_id
        self.current_task = None
        self.current_timestamp = None
        self.start_time = None
        self.matches_processing = 0
        self.markets_completed = 0
        self.markets_total = 0
        self.status = "idle"  # idle, busy, stopping
        self.lock = threading.Lock()
        
        # Worker personalities (for fun!)
        self.names = [
            "⚡ Speedy Gonzales",
            "🦸 The Terminator", 
            "🧙 The Professor",
            "💪 The Muscle",
            "🎯 Deadshot",
            "🦊 The Fox",
            "🐢 The Tortoise",
            "🦅 The Eagle"
        ]
        self.personality = self.names[(worker_id - 1) % len(self.names)]
    
    def get_display_name(self) -> str:
        """Get the full display name with current status"""
        with self.lock:
            if self.status == "idle":
                return f"{Colors.BLUE}⚪ {self.personality} (Idle){Colors.END}"
            elif self.status == "busy":
                progress = f"{self.markets_completed}/{self.markets_total}" if self.markets_total > 0 else ""
                time_left = ""
                if self.start_time:
                    elapsed = int((datetime.now() - self.start_time).total_seconds())
                    time_left = f" [{elapsed}s]"
                
                return (f"{Colors.GREEN}🟢 {self.personality}{Colors.END} "
                       f"processing {Colors.YELLOW}{self.current_timestamp}{Colors.END} "
                       f"{Colors.CYAN}({progress} markets{time_left}){Colors.END}")
            elif self.status == "stopping":
                return f"{Colors.RED}🔴 {self.personality} (Stopping){Colors.END}"
    
    def get_short_name(self) -> str:
        """Get short name for compact display"""
        emoji = self.personality.split()[0]
        return f"{emoji}W{self.worker_id}"
    
    def start_task(self, timestamp: str, total_markets: int):
        """Mark worker as busy with a task"""
        with self.lock:
            self.current_task = timestamp
            self.current_timestamp = timestamp
            self.start_time = datetime.now()
            self.matches_processing = 0
            self.markets_completed = 0
            self.markets_total = total_markets
            self.status = "busy"
    
    def update_progress(self, completed: int = 1):
        """Update market completion progress"""
        with self.lock:
            self.markets_completed += completed
    
    def complete_task(self):
        """Mark worker as idle"""
        with self.lock:
            self.current_task = None
            self.current_timestamp = None
            self.start_time = None
            self.matches_processing = 0
            self.markets_completed = 0
            self.markets_total = 0
            self.status = "idle"
    
    def get_status_dict(self) -> Dict:
        """Get worker status as dictionary"""
        with self.lock:
            return {
                "worker_id": self.worker_id,
                "personality": self.personality,
                "status": self.status,
                "current_timestamp": self.current_timestamp,
                "progress": f"{self.markets_completed}/{self.markets_total}",
                "elapsed": int((datetime.now() - self.start_time).total_seconds()) if self.start_time else 0
            }


class WorkerManager:
    """Manages smart workers with descriptive names"""
    
    def __init__(self, max_workers=4):
        self.max_workers = max_workers
        self.workers = [SmartWorker(i+1) for i in range(max_workers)]
        self.executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="SmartWorker")
        self.active_futures = {}
        self.lock = threading.Lock()
        
    def submit_task(self, worker_id, task_func, *args, **kwargs):
        """Submit a task to a specific worker with proper naming"""
        worker = self.workers[worker_id - 1]
        timestamp = args[0]  # First arg is timestamp
        total_markets = len(ALL_MARKETS)
        
        # Mark worker as busy
        worker.start_task(timestamp, total_markets)
        
        # Submit the task
        future = self.executor.submit(task_func, *args, **kwargs)
        
        with self.lock:
            self.active_futures[future] = {
                'worker_id': worker_id,
                'start_time': datetime.now(),
                'timestamp': timestamp,
                'worker': worker
            }
        return future
    
    def get_available_worker(self):
        """Get the ID of the first idle worker, or least busy if all busy"""
        with self.lock:
            # First, look for idle workers
            for worker in self.workers:
                if worker.status == "idle":
                    return worker.worker_id
            
            # If all busy, find the one with most progress (closest to finishing)
            best_worker = min(self.workers, 
                key=lambda w: (w.markets_total - w.markets_completed) if w.markets_total > 0 else 999)
            return best_worker.worker_id
    
    def update_worker_progress(self, worker_id: int, completed: int = 1):
        """Update a worker's progress"""
        if 1 <= worker_id <= len(self.workers):
            self.workers[worker_id - 1].update_progress(completed)
    
    def complete_task(self, future):
        """Mark a task as completed"""
        with self.lock:
            if future in self.active_futures:
                info = self.active_futures[future]
                worker_id = info['worker_id']
                self.workers[worker_id - 1].complete_task()
                del self.active_futures[future]
    
    def cleanup_finished(self):
        """Remove finished futures from tracking"""
        with self.lock:
            finished = [f for f in self.active_futures if f.done()]
            for f in finished:
                try:
                    f.result(timeout=0)
                except Exception as e:
                    info = self.active_futures[f]
                    worker_id = info['worker_id']
                    timestamp = info['timestamp']
                    print(f"{Colors.RED}❌ Worker {self.workers[worker_id-1].get_short_name()} failed for {timestamp}: {e}{Colors.END}")
                finally:
                    self.workers[info['worker_id'] - 1].complete_task()
                    del self.active_futures[f]
    
    def get_worker_status_display(self) -> str:
        """Get a formatted display of all worker statuses"""
        self.cleanup_finished()
        lines = []
        for worker in self.workers:
            lines.append(f"  {worker.get_display_name()}")
        return "\n".join(lines)
    
    def get_compact_status(self) -> str:
        """Get compact worker status for progress lines"""
        self.cleanup_finished()
        statuses = []
        for worker in self.workers:
            if worker.status == "busy":
                statuses.append(f"{worker.get_short_name()}({worker.markets_completed}/{worker.markets_total})")
            else:
                statuses.append(f"{worker.get_short_name()}(idle)")
        return " | ".join(statuses)
    
    def get_active_count(self) -> int:
        """Get number of active workers"""
        self.cleanup_finished()
        return sum(1 for w in self.workers if w.status == "busy")
    
    def shutdown(self):
        """Shutdown the executor gracefully"""
        self.executor.shutdown(wait=True)

# Global worker manager
worker_manager = WorkerManager(max_workers=MAX_WORKERS)

# Track processing statistics
class ProcessingStats:
    def __init__(self):
        self.timestamps_discovered = 0
        self.timestamps_new = 0
        self.timestamps_duplicate = 0
        self.timestamps_validated = 0
        self.timestamps_processed = 0
        self.timestamps_skipped_timer = 0
        self.api_calls_made = 0
        self.api_calls_succeeded = 0
        self.api_calls_failed = 0
        self.matches_saved = 0
        self.odds_saved = 0
        self.start_time = datetime.now()
        self.lock = threading.Lock()
    
    def increment(self, stat: str, value: int = 1):
        with self.lock:
            current = getattr(self, stat, 0)
            setattr(self, stat, current + value)
    
    def reset(self):
        with self.lock:
            self.timestamps_discovered = 0
            self.timestamps_new = 0
            self.timestamps_duplicate = 0
            self.timestamps_validated = 0
            self.timestamps_processed = 0
            self.timestamps_skipped_timer = 0
            self.api_calls_made = 0
            self.api_calls_succeeded = 0
            self.api_calls_failed = 0
            self.matches_saved = 0
            self.odds_saved = 0
            self.start_time = datetime.now()
    
    def get_summary(self) -> Dict:
        elapsed = (datetime.now() - self.start_time).total_seconds()
        with self.lock:
            return {
                "timestamps_discovered": self.timestamps_discovered,
                "timestamps_new": self.timestamps_new,
                "timestamps_duplicate": self.timestamps_duplicate,
                "timestamps_validated": self.timestamps_validated,
                "timestamps_processed": self.timestamps_processed,
                "timestamps_skipped_timer": self.timestamps_skipped_timer,
                "api_calls_made": self.api_calls_made,
                "api_calls_succeeded": self.api_calls_succeeded,
                "api_calls_failed": self.api_calls_failed,
                "matches_saved": self.matches_saved,
                "odds_saved": self.odds_saved,
                "elapsed_seconds": round(elapsed, 1),
                "calls_per_second": round(self.api_calls_made / elapsed if elapsed > 0 else 0, 2)
            }

stats = ProcessingStats()

# Process tracking database
TRACKING_DB = "process_tracking.db"

class Colors:
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    RED = '\033[91m'
    CYAN = '\033[96m'
    BOLD = '\033[1m'
    UNDERLINE = '\033[4m'
    END = '\033[0m'


# ============================================
# DATABASE SETUP (unchanged)
# ============================================
def setup_databases():
    """Set up both main and tracking databases"""
    # Main data database
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    
    # Timestamps table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS timestamps (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT UNIQUE,
            round_id TEXT,
            round_number TEXT,
            season_id TEXT,
            has_matches INTEGER DEFAULT 0,
            validation_status TEXT,
            validation_time TIMESTAMP,
            processing_started TIMESTAMP,
            processing_completed TIMESTAMP,
            processing_status TEXT DEFAULT 'pending',
            worker_id INTEGER,
            worker_name TEXT,
            batch_id TEXT,
            first_seen TIMESTAMP,
            last_seen TIMESTAMP,
            last_collected TIMESTAMP,
            collection_count INTEGER DEFAULT 0,
            timer_check_time TIMESTAMP,
            seconds_remaining INTEGER,
            timer_status TEXT
        )
    ''')
    
    # Collection history table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS collection_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            collection_time TIMESTAMP,
            batch_id TEXT,
            mode TEXT,
            worker_id INTEGER,
            worker_name TEXT,
            matches_collected INTEGER,
            odds_collected INTEGER,
            status TEXT,
            UNIQUE(timestamp, collection_time)
        )
    ''')
    
    # Timer check log table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS timer_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            check_time TIMESTAMP,
            seconds_remaining INTEGER,
            should_process INTEGER,
            action_taken TEXT,
            batch_id TEXT
        )
    ''')
    
    # Validation results table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS validations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            validated_at TIMESTAMP,
            match_count INTEGER,
            pre_match_count INTEGER,
            live_count INTEGER,
            finished_count INTEGER,
            unknown_count INTEGER,
            is_valid INTEGER,
            validation_message TEXT,
            FOREIGN KEY (timestamp) REFERENCES timestamps(timestamp)
        )
    ''')
    
    # API responses table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS api_responses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            market_id TEXT,
            request_url TEXT,
            response_json TEXT,
            fetched_at TIMESTAMP,
            status_code INTEGER,
            match_count INTEGER DEFAULT 0,
            worker_id INTEGER,
            worker_name TEXT,
            saved_successfully INTEGER DEFAULT 1,
            UNIQUE(timestamp, market_id)
        )
    ''')
    
    # Matches table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS matches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            parent_match_id TEXT UNIQUE,
            home_team TEXT,
            away_team TEXT,
            start_time TEXT,
            round_id TEXT,
            season_id TEXT,
            match_status TEXT,
            match_status_type TEXT,
            has_markets INTEGER DEFAULT 0,
            result TEXT,
            previous_score TEXT,
            match_state TEXT,
            first_seen TIMESTAMP,
            last_updated TIMESTAMP
        )
    ''')
    
    # Odds table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS odds (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            parent_match_id TEXT,
            market_id TEXT,
            outcome_name TEXT,
            odd_value TEXT,
            fetched_at TIMESTAMP,
            batch_id TEXT,
            worker_id INTEGER,
            worker_name TEXT,
            FOREIGN KEY (parent_match_id) REFERENCES matches(parent_match_id)
        )
    ''')
    
    # Batches table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS batches (
            id TEXT PRIMARY KEY,
            session_id TEXT,
            created_at TIMESTAMP,
            timestamp_count INTEGER,
            market_count INTEGER,
            total_tasks INTEGER,
            completed_tasks INTEGER DEFAULT 0,
            failed_tasks INTEGER DEFAULT 0,
            skipped_timer_tasks INTEGER DEFAULT 0,
            duplicate_skipped INTEGER DEFAULT 0,
            status TEXT DEFAULT 'active',
            completed_at TIMESTAMP,
            mode TEXT
        )
    ''')
    
    # Worker statistics table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS worker_stats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker_id INTEGER,
            worker_name TEXT,
            session_id TEXT,
            timestamps_processed INTEGER DEFAULT 0,
            api_calls_made INTEGER DEFAULT 0,
            matches_saved INTEGER DEFAULT 0,
            odds_saved INTEGER DEFAULT 0,
            start_time TIMESTAMP,
            last_active TIMESTAMP
        )
    ''')
    
    conn.commit()
    conn.close()
    
    # Tracking database
    conn = sqlite3.connect(TRACKING_DB)
    cursor = conn.cursor()
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS process_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TIMESTAMP,
            event_type TEXT,
            details TEXT,
            stats_snapshot TEXT
        )
    ''')
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS errors (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TIMESTAMP,
            error_type TEXT,
            error_message TEXT,
            context TEXT,
            worker_id INTEGER,
            worker_name TEXT,
            recovered INTEGER DEFAULT 0
        )
    ''')
    
    # Continuous mode tracking
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS continuous_mode_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cycle_number INTEGER,
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            timestamps_found INTEGER,
            new_timestamps INTEGER,
            duplicates_skipped INTEGER,
            processed_count INTEGER,
            status TEXT
        )
    ''')
    
    conn.commit()
    conn.close()
    
    print(f"{Colors.GREEN}✓ Databases initialized{Colors.END}")


# ============================================
# LOGGING FUNCTIONS (updated with worker names)
# ============================================
def log_event(event_type: str, details: str = ""):
    """Log an event to tracking database"""
    try:
        conn = sqlite3.connect(TRACKING_DB)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO process_log (timestamp, event_type, details, stats_snapshot)
            VALUES (?, ?, ?, ?)
        ''', (datetime.now().isoformat(), event_type, details, json.dumps(stats.get_summary())))
        conn.commit()
        conn.close()
    except:
        pass


def log_error(error_type: str, error_message: str, context: str = "", worker_id: int = None, worker_name: str = None):
    """Log an error to tracking database"""
    try:
        conn = sqlite3.connect(TRACKING_DB)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO errors (timestamp, error_type, error_message, context, worker_id, worker_name)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (datetime.now().isoformat(), error_type, error_message, context, worker_id, worker_name))
        conn.commit()
        conn.close()
    except:
        pass


# ============================================
# DUPLICATE DETECTION FUNCTIONS
# ============================================
def get_collected_timestamps(hours_back: int = 24) -> Set[str]:
    """Get set of timestamps already collected within specified hours"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        cutoff_time = (datetime.now() - timedelta(hours=hours_back)).isoformat()
        
        cursor.execute('''
            SELECT DISTINCT timestamp 
            FROM timestamps 
            WHERE processing_status = 'completed' 
            AND processing_completed > ?
        ''', (cutoff_time,))
        
        collected = {row[0] for row in cursor.fetchall()}
        conn.close()
        
        return collected
    except Exception as e:
        log_error("duplicate_check", str(e))
        return set()


def filter_new_timestamps(timestamps: List[Dict], hours_back: int = 24) -> Tuple[List[Dict], int]:
    """Filter out timestamps that have already been collected"""
    collected = get_collected_timestamps(hours_back)
    
    new_timestamps = []
    duplicate_count = 0
    
    for ts in timestamps:
        if ts['timestamp'] in collected:
            duplicate_count += 1
        else:
            new_timestamps.append(ts)
    
    return new_timestamps, duplicate_count


# ============================================
# TIMER CHECKING FUNCTIONS
# ============================================
def check_timestamp_timer(timestamp: str) -> Tuple[bool, int]:
    """Check if a timestamp has enough time remaining"""
    try:
        match_time = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
        now = datetime.now()
        
        seconds_remaining = (match_time - now).total_seconds()
        
        if seconds_remaining < 0:
            return False, int(seconds_remaining)
        
        should_process = seconds_remaining >= MIN_TIME_REMAINING
        
        return should_process, int(seconds_remaining)
        
    except Exception as e:
        print(f"{Colors.RED}Timer check error: {e}{Colors.END}")
        return False, 0


def get_timestamp_status_emoji(seconds: int) -> str:
    """Get emoji based on time remaining"""
    if seconds < 0:
        return "❌"
    elif seconds < 30:
        return "⚠️"
    elif seconds < 60:
        return "⚡"
    elif seconds < 300:
        return "🟡"
    else:
        return "🟢"


def validate_timestamp_with_timer(timestamp: str, batch_id: str = None) -> Tuple[bool, int, str]:
    """Validate a timestamp based on timer"""
    should_process, seconds = check_timestamp_timer(timestamp)
    
    # Log timer check
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO timer_log (timestamp, check_time, seconds_remaining, should_process, action_taken, batch_id)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (
            timestamp,
            datetime.now().isoformat(),
            seconds,
            1 if should_process else 0,
            'process' if should_process else 'skip',
            batch_id
        ))
        
        cursor.execute('''
            UPDATE timestamps 
            SET timer_check_time = ?,
                seconds_remaining = ?,
                timer_status = ?
            WHERE timestamp = ?
        ''', (
            datetime.now().isoformat(),
            seconds,
            'active' if seconds >= MIN_TIME_REMAINING else 'expiring' if seconds >= 0 else 'expired',
            timestamp
        ))
        
        conn.commit()
        conn.close()
    except Exception as e:
        log_error("timer_log", str(e), timestamp)
    
    if seconds < 0:
        message = f"⏰ EXPIRED ({abs(seconds)} seconds ago)"
    elif seconds < MIN_TIME_REMAINING:
        message = f"⚠️ CRITICAL: Only {seconds}s remaining (<{MIN_TIME_REMAINING}s)"
    else:
        message = f"✓ OK: {seconds}s remaining"
    
    return should_process, seconds, message


# ============================================
# BATCH MANAGEMENT FUNCTIONS
# ============================================
def create_batch(batch_id: str, session_id: str, timestamps: List[str], markets: List[str], mode: str = "single") -> bool:
    """Create a new batch in database"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO batches (id, session_id, created_at, timestamp_count, market_count, 
                                total_tasks, status, mode)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ''', (batch_id, session_id, datetime.now().isoformat(), 
              len(timestamps), len(markets), 
              len(timestamps) * len(markets), 'active', mode))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        log_error("batch_creation", str(e), f"batch_id: {batch_id}")
        return False


def update_batch_progress(batch_id: str, completed: int = 1, failed: int = 0):
    """Update batch progress"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        cursor.execute('''
            UPDATE batches 
            SET completed_tasks = completed_tasks + ?,
                failed_tasks = failed_tasks + ?
            WHERE id = ?
        ''', (completed, failed, batch_id))
        conn.commit()
        conn.close()
    except Exception as e:
        log_error("batch_update", str(e), f"batch_id: {batch_id}")


def complete_batch(batch_id: str):
    """Mark batch as completed"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        cursor.execute('''
            UPDATE batches 
            SET status = 'completed', completed_at = ?
            WHERE id = ?
        ''', (datetime.now().isoformat(), batch_id))
        conn.commit()
        conn.close()
    except Exception as e:
        log_error("batch_completion", str(e), f"batch_id: {batch_id}")


# ============================================
# DATA SAVING FUNCTIONS (updated with worker names)
# ============================================
def save_validation_result(timestamp: str, match_counts: Dict):
    """Save validation results immediately"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT OR REPLACE INTO validations
            (timestamp, validated_at, match_count, pre_match_count, live_count, 
             finished_count, unknown_count, is_valid, validation_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            timestamp,
            datetime.now().isoformat(),
            match_counts.get('total', 0),
            match_counts.get('pre_match', 0),
            match_counts.get('live', 0),
            match_counts.get('finished', 0),
            match_counts.get('unknown', 0),
            1 if match_counts.get('pre_match', 0) > 0 else 0,
            match_counts.get('message', '')
        ))
        
        cursor.execute('''
            UPDATE timestamps 
            SET validation_status = ?,
                validation_time = ?,
                processing_status = CASE 
                    WHEN ? > 0 THEN 'validated' 
                    ELSE 'invalid' 
                END
            WHERE timestamp = ?
        ''', (
            match_counts.get('message', ''),
            datetime.now().isoformat(),
            match_counts.get('pre_match', 0),
            timestamp
        ))
        
        conn.commit()
        conn.close()
        stats.increment('timestamps_validated')
        
    except Exception as e:
        log_error("save_validation", str(e), f"timestamp: {timestamp}")


def save_api_response_immediate(timestamp: str, market_id: str, response: Dict, status_code: int, worker_id: int = None):
    """Save API response immediately after receiving it"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        match_count = 0
        worker_name = None
        if worker_id:
            worker_name = worker_manager.workers[worker_id - 1].personality if worker_id <= len(worker_manager.workers) else None
        
        if response and 'data' in response:
            matches = response['data'].get('matches', [])
            match_count = len(matches)
        
        cursor.execute('''
            INSERT OR REPLACE INTO api_responses
            (timestamp, market_id, request_url, response_json, fetched_at, status_code, match_count, worker_id, worker_name)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            timestamp,
            market_id,
            f"{BASE_URL}?competition_id={COMPETITION_ID}&period={timestamp.replace(' ', '+')}&sub_type_id={market_id}",
            json.dumps(response) if response else '{}',
            datetime.now().isoformat(),
            status_code,
            match_count,
            worker_id,
            worker_name
        ))
        
        conn.commit()
        conn.close()
        stats.increment('api_calls_made')
        if status_code == 200:
            stats.increment('api_calls_succeeded')
        else:
            stats.increment('api_calls_failed')
            
    except Exception as e:
        log_error("save_response", str(e), f"{timestamp}_{market_id}", worker_id)


def save_match_data_immediate(match: Dict, batch_id: str = None, worker_id: int = None):
    """Save match data immediately after parsing"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        parent_match_id = match.get('parent_match_id')
        if not parent_match_id:
            return
        
        worker_name = None
        if worker_id:
            worker_name = worker_manager.workers[worker_id - 1].personality if worker_id <= len(worker_manager.workers) else None
        
        state_info = determine_match_state(match)
        
        cursor.execute('''
            INSERT OR REPLACE INTO matches
            (parent_match_id, home_team, away_team, start_time, round_id, season_id,
             match_status, match_status_type, has_markets, result, previous_score,
             match_state, first_seen, last_updated)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, COALESCE(
                (SELECT first_seen FROM matches WHERE parent_match_id = ?),
                ?
            ), ?)
        ''', (
            parent_match_id,
            match.get('home_team'),
            match.get('away_team'),
            match.get('start_time'),
            match.get('round_id'),
            match.get('season_id'),
            str(match.get('status', '')),
            type(match.get('status')).__name__ if match.get('status') is not None else 'None',
            1 if state_info['has_markets'] else 0,
            match.get('result', ''),
            match.get('previous_score', '0'),
            state_info['state'],
            parent_match_id,
            datetime.now().isoformat(),
            datetime.now().isoformat()
        ))
        
        conn.commit()
        stats.increment('matches_saved')
        
        markets = match.get('markets', [])
        for market in markets:
            market_id = market.get('sub_type_id')
            outcomes = market.get('outcomes', [])
            
            for outcome in outcomes:
                outcome_name = outcome.get('outcome_name')
                odd_value = outcome.get('odd_value')
                
                if outcome_name and odd_value:
                    cursor.execute('''
                        INSERT INTO odds
                        (parent_match_id, market_id, outcome_name, odd_value, fetched_at, batch_id, worker_id, worker_name)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ''', (parent_match_id, market_id, outcome_name, odd_value, 
                          datetime.now().isoformat(), batch_id, worker_id, worker_name))
                    stats.increment('odds_saved')
        
        conn.commit()
        conn.close()
        
    except Exception as e:
        log_error("save_match", str(e), f"match: {match.get('parent_match_id')}", worker_id, worker_name)


# ============================================
# MATCH STATE DETECTION
# ============================================
def determine_match_state(match: Dict) -> Dict:
    """Determine the state of a match using multiple indicators"""
    status = match.get('status')
    status_type = type(status).__name__
    has_markets = 'markets' in match and len(match.get('markets', [])) > 0
    result = match.get('result')
    previous_score = match.get('previous_score', '0')
    start_time = match.get('start_time')
    
    now = datetime.now()
    match_state = "unknown"
    confidence = 0
    indicators = []
    
    if has_markets:
        indicators.append("has_markets")
        if result and result != "0:0":
            match_state = "live"
            confidence = 3
        else:
            match_state = "pre_match"
            confidence = 5
    
    if status is not None:
        status_str = str(status)
        indicators.append(f"status={status_str}")
        
        if status_str == "0" or status == 0:
            if match_state == "unknown":
                match_state = "pre_match"
                confidence = 4
        elif status_str == "1" or status == 1:
            if match_state == "unknown":
                match_state = "live"
                confidence = 3
        elif status_str == "2" or status == 2:
            match_state = "halftime"
            confidence = 3
        elif status_str == "3" or status == 3:
            match_state = "finished"
            confidence = 4
    
    if result and result != "0:0":
        indicators.append(f"result={result}")
        if match_state not in ["finished", "live"]:
            if previous_score != result:
                match_state = "live"
                confidence = 2
            else:
                match_state = "finished"
                confidence = 3
    
    if previous_score != "0":
        indicators.append(f"previous_score={previous_score}")
        if match_state == "unknown":
            match_state = "live"
            confidence = 2
    
    if match_state == "unknown":
        match_state = "pre_match"
        confidence = 1
    
    return {
        "state": match_state,
        "confidence": confidence,
        "indicators": indicators,
        "has_markets": has_markets,
        "status_value": status,
        "status_type": status_type
    }


# ============================================
# UPDATED: IMMEDIATE PROCESSING WORKER with progress tracking
# ============================================
def process_timestamp_immediate(timestamp: str, pre_match_count: int, seconds_remaining: int, 
                                 batch_id: str, mode: str, worker_id: int):
    """
    Process a single timestamp immediately upon validation
    This runs in its own worker thread with progress tracking
    """
    worker = worker_manager.workers[worker_id - 1]
    worker_short = worker.get_short_name()
    
    print(f"\n{Colors.BOLD}{Colors.GREEN}👤 {worker.get_display_name()}{Colors.END}")
    print(f"{Colors.GREEN}   → Starting work on {Colors.YELLOW}{timestamp}{Colors.GREEN} ({pre_match_count} matches, {seconds_remaining}s left){Colors.END}")
    
    # Update timestamp record with worker info
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        cursor.execute('''
            UPDATE timestamps 
            SET processing_started = ?,
                processing_status = 'processing',
                worker_id = ?,
                worker_name = ?
            WHERE timestamp = ?
        ''', (datetime.now().isoformat(), worker_id, worker.personality, timestamp))
        conn.commit()
        conn.close()
    except Exception as e:
        log_error("worker_start", str(e), timestamp, worker_id, worker.personality)
    
    markets_processed = 0
    markets_failed = 0
    matches_collected = 0
    odds_collected = 0
    
    # Process each market for this timestamp
    total_markets = len(ALL_MARKETS)
    for idx, market in enumerate(ALL_MARKETS):
        market_id = market['id']
        market_name = market['name']
        market_num = idx + 1
        
        # Check timer periodically
        if markets_processed > 0 and markets_processed % 5 == 0:
            should_continue, remaining, _ = validate_timestamp_with_timer(timestamp, batch_id)
            if not should_continue:
                print(f"{Colors.YELLOW}    {worker_short} stopping early - timer expired ({remaining}s left){Colors.END}")
                stats.increment('timestamps_skipped_timer')
                break
        
        # Show progress with worker name
        print(f"{Colors.YELLOW}    {worker_short} [{market_num}/{total_markets}] fetching {market_name}...{Colors.END}", end="", flush=True)
        
        # Make API call
        formatted_ts = timestamp.replace(' ', '+')
        url = (f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&period={formatted_ts}"
               f"&sub_type_id={market_id}&level={LEVEL}&platform={PLATFORM}"
               f"&view={VIEW}&auto=false&resource=virtuals")
        
        try:
            response = requests.get(url, headers=HEADERS, timeout=10)
            
            # Save response immediately
            if response.status_code == 200:
                data = response.json()
                save_api_response_immediate(timestamp, market_id, data, 200, worker_id)
                
                # Parse and save matches/odds immediately
                matches = data.get('data', {}).get('matches', [])
                for match in matches:
                    save_match_data_immediate(match, batch_id, worker_id)
                    matches_collected += 1
                    odds_collected += len(match.get('markets', [])) * 3  # Approximate
                
                print(f"\r{Colors.GREEN}    {worker_short} ✓ {market_name}{Colors.END}")
                markets_processed += 1
                update_batch_progress(batch_id, completed=1, failed=0)
                
                # Update worker progress
                worker_manager.update_worker_progress(worker_id)
            else:
                save_api_response_immediate(timestamp, market_id, None, response.status_code, worker_id)
                print(f"\r{Colors.RED}    {worker_short} ✗ {market_name} (HTTP {response.status_code}){Colors.END}")
                markets_failed += 1
                update_batch_progress(batch_id, completed=0, failed=1)
                worker_manager.update_worker_progress(worker_id)
            
        except Exception as e:
            print(f"\r{Colors.RED}    {worker_short} ✗ {market_name} (Error: {e}){Colors.END}")
            save_api_response_immediate(timestamp, market_id, None, 0, worker_id)
            markets_failed += 1
            update_batch_progress(batch_id, completed=0, failed=1)
            log_error("api_call", str(e), f"{timestamp}_{market_id}", worker_id, worker.personality)
            worker_manager.update_worker_progress(worker_id)
        
        time.sleep(REQUEST_DELAY)
    
    # Final timer check
    _, final_seconds, _ = validate_timestamp_with_timer(timestamp, batch_id)
    
    print(f"{Colors.CYAN}    {worker_short} COMPLETED: {markets_processed}/{total_markets} markets, {markets_failed} failed (final timer: {final_seconds}s){Colors.END}")
    
    # Mark timestamp as collected
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        now = datetime.now().isoformat()
        
        # Update timestamps table
        cursor.execute('''
            UPDATE timestamps 
            SET processing_completed = ?,
                processing_status = 'completed',
                seconds_remaining = ?,
                last_collected = ?,
                collection_count = COALESCE(collection_count, 0) + 1
            WHERE timestamp = ?
        ''', (now, final_seconds, now, timestamp))
        
        # Add to collection history
        cursor.execute('''
            INSERT INTO collection_history 
            (timestamp, collection_time, batch_id, mode, worker_id, worker_name, matches_collected, odds_collected, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'success')
        ''', (timestamp, now, batch_id, mode, worker_id, worker.personality, matches_collected, odds_collected))
        
        conn.commit()
        conn.close()
    except Exception as e:
        log_error("mark_collected", str(e), timestamp, worker_id, worker.personality)
    
    stats.increment('timestamps_processed')
    
    # Update worker stats
    try:
        conn = sqlite3.connect(TRACKING_DB)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO worker_stats 
            (worker_id, worker_name, session_id, timestamps_processed, api_calls_made, matches_saved, odds_saved, last_active)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ''', (worker_id, worker.personality, batch_id.split('_')[1], 1, markets_processed + markets_failed, 
              matches_collected, odds_collected, datetime.now().isoformat()))
        conn.commit()
        conn.close()
    except:
        pass
    
    print(f"{Colors.GREEN}   ✓ {worker_short} FINISHED: {timestamp}{Colors.END}")


# ============================================
# UPDATED: VALIDATION AND IMMEDIATE PROCESSING with worker display
# ============================================
def validate_and_process_timestamp(ts: Dict, session_id: str, batch_id: str, mode: str):
    """
    Validate a timestamp and immediately process it if valid
    This is the key function - it processes each timestamp right away
    """
    timestamp = ts['timestamp']
    
    # Check timer first
    should_process, seconds_remaining, timer_message = validate_timestamp_with_timer(timestamp, batch_id)
    
    if not should_process:
        if seconds_remaining < 0:
            print(f"{Colors.RED}  ⏰ SKIP (Timer): {timestamp} - EXPIRED ({abs(seconds_remaining)}s ago){Colors.END}")
        else:
            print(f"{Colors.YELLOW}  ⏰ SKIP (Timer): {timestamp} - Only {seconds_remaining}s remaining (<{MIN_TIME_REMAINING}s){Colors.END}")
        stats.increment('timestamps_skipped_timer')
        
        try:
            conn = sqlite3.connect('odibets_data.db')
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE batches SET skipped_timer_tasks = skipped_timer_tasks + 1 WHERE id = ?
            ''', (batch_id,))
            conn.commit()
            conn.close()
        except:
            pass
        return
    
    # Now validate matches
    print(f"{Colors.BLUE}  🔎 Validating {timestamp} ({timer_message})...{Colors.END}", end="", flush=True)
    
    formatted_ts = timestamp.replace(' ', '+')
    url = (f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&period={formatted_ts}"
           f"&level=4&platform={PLATFORM}&view={VIEW}&auto=false&resource=virtuals")
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        
        if response.status_code != 200:
            print(f"\r{Colors.RED}  🔎 Validation failed (HTTP {response.status_code}){Colors.END}")
            return
        
        data = response.json()
        matches = data.get('data', {}).get('matches', [])
        
        # Analyze matches
        pre_match_count = 0
        live_count = 0
        finished_count = 0
        unknown_count = 0
        
        for match in matches:
            state_info = determine_match_state(match)
            if state_info["state"] == "pre_match":
                pre_match_count += 1
            elif state_info["state"] in ["live", "halftime"]:
                live_count += 1
            elif state_info["state"] == "finished":
                finished_count += 1
            else:
                unknown_count += 1
        
        match_counts = {
            'total': len(matches),
            'pre_match': pre_match_count,
            'live': live_count,
            'finished': finished_count,
            'unknown': unknown_count,
            'message': f"Pre-match: {pre_match_count}, Live: {live_count}, Finished: {finished_count}"
        }
        
        # Save validation results
        save_validation_result(timestamp, match_counts)
        
        # Visual feedback
        if len(matches) > 0:
            total = len(matches)
            pre_pct = (pre_match_count / total) * 100
            live_pct = (live_count / total) * 100
            finished_pct = (finished_count / total) * 100
            
            bar_length = 20
            pre_blocks = int((pre_pct / 100) * bar_length)
            live_blocks = int((live_pct / 100) * bar_length)
            finished_blocks = int((finished_pct / 100) * bar_length)
            
            bar = ""
            bar += f"{Colors.GREEN}{'█' * pre_blocks}{Colors.END}"
            bar += f"{Colors.YELLOW}{'█' * live_blocks}{Colors.END}"
            bar += f"{Colors.RED}{'█' * finished_blocks}{Colors.END}"
            bar += f"{Colors.BLUE}{'░' * (bar_length - pre_blocks - live_blocks - finished_blocks)}{Colors.END}"
            
            timer_emoji = get_timestamp_status_emoji(seconds_remaining)
            
            if pre_match_count > 0:
                print(f"\r{Colors.GREEN}  {timer_emoji} VALID: {pre_match_count} pre-match {bar} ({seconds_remaining}s left){Colors.END}")
                
                # Get available worker
                worker_id = worker_manager.get_available_worker()
                worker = worker_manager.workers[worker_id - 1]
                
                print(f"{Colors.CYAN}     → Assigning to {worker.get_short_name()} ({worker.personality}) for immediate processing{Colors.END}")
                
                # Submit task to worker - starts immediately
                worker_manager.submit_task(
                    worker_id,
                    process_timestamp_immediate,
                    timestamp, pre_match_count, seconds_remaining,
                    batch_id, mode, worker_id
                )
                
                # Show current worker status
                if worker_manager.get_active_count() > 0:
                    print(f"{Colors.BLUE}     Current workers: {worker_manager.get_compact_status()}{Colors.END}")
                
                # Small delay to let worker start
                time.sleep(0.1)
                
            else:
                print(f"\r{Colors.YELLOW}  {timer_emoji} SKIP: {live_count} live, {finished_count} finished {bar}{Colors.END}")
        else:
            print(f"\r{Colors.YELLOW}  ⏰ SKIP: No matches{Colors.END}")
        
    except Exception as e:
        print(f"\r{Colors.RED}  🔎 Validation error: {e}{Colors.END}")
        log_error("validation", str(e), timestamp)


# ============================================
# SINGLE MODE SCAN (updated with worker display)
# ============================================
def run_single_mode():
    """Run a single scan cycle with duplicate detection and immediate processing"""
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   SINGLE MODE SCAN - IMMEDIATE PROCESSING{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.YELLOW}⏰ Timer threshold: {MIN_TIME_REMAINING} seconds minimum{Colors.END}")
    print(f"{Colors.YELLOW}👥 Workers available:{Colors.END}")
    print(worker_manager.get_worker_status_display())
    
    session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    batch_id = f"single_{session_id}"
    
    log_event("single_mode_start", f"session_id: {session_id}")
    stats.reset()
    
    # Step 1: Discover timestamps
    print(f"\n{Colors.BOLD}{Colors.BLUE}📅 Discovering timestamps...{Colors.END}")
    url = f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&level=3&platform={PLATFORM}&view={VIEW}&resource=virtuals"
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        data = response.json()
        periods = data.get('data', {}).get('periods', [])
        
        all_timestamps = []
        for period in periods:
            all_timestamps.append({
                'timestamp': period.get('start_time'),
                'round_id': period.get('round_id'),
                'round_number': period.get('round_number'),
                'season_id': period.get('season_id')
            })
        
        stats.timestamps_discovered = len(all_timestamps)
        print(f"{Colors.GREEN}✓ Found {len(all_timestamps)} timestamps{Colors.END}")
        
        if not all_timestamps:
            print(f"{Colors.RED}❌ No timestamps found{Colors.END}")
            return
        
        # Step 2: Filter out duplicates
        print(f"\n{Colors.BOLD}{Colors.BLUE}🔍 Checking for duplicates...{Colors.END}")
        new_timestamps, duplicate_count = filter_new_timestamps(all_timestamps)
        stats.timestamps_new = len(new_timestamps)
        stats.timestamps_duplicate = duplicate_count
        
        print(f"{Colors.GREEN}✓ New timestamps: {len(new_timestamps)}{Colors.END}")
        if duplicate_count > 0:
            print(f"{Colors.YELLOW}✓ Duplicates skipped: {duplicate_count}{Colors.END}")
        
        if not new_timestamps:
            print(f"{Colors.YELLOW}⚠ No new timestamps to process{Colors.END}")
            return
        
        # Initialize timestamp records for new timestamps
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        now = datetime.now().isoformat()
        for ts in new_timestamps:
            cursor.execute('''
                INSERT OR IGNORE INTO timestamps 
                (timestamp, round_id, round_number, season_id, first_seen, last_seen, processing_status)
                VALUES (?, ?, ?, ?, ?, ?, 'pending')
            ''', (ts['timestamp'], ts['round_id'], ts['round_number'], ts['season_id'], now, now))
        conn.commit()
        conn.close()
        
    except Exception as e:
        print(f"{Colors.RED}❌ Discovery error: {e}{Colors.END}")
        log_error("discovery", str(e))
        return
    
    # Step 3: Create batch record
    create_batch(batch_id, session_id, [ts['timestamp'] for ts in new_timestamps], 
                 [m['id'] for m in ALL_MARKETS], "single")
    
    # Step 4: Process each timestamp - IMMEDIATELY upon validation
    print(f"\n{Colors.BOLD}{Colors.BLUE}🔍 Validating and processing timestamps...{Colors.END}")
    print(f"{Colors.BLUE}   (Each timestamp starts processing as soon as validated){Colors.END}")
    
    for i, ts in enumerate(new_timestamps):
        print(f"{Colors.BLUE}  [{i+1}/{len(new_timestamps)}]{Colors.END}", end="")
        validate_and_process_timestamp(ts, session_id, batch_id, "single")
        
        # Small delay between validations
        if i < len(new_timestamps) - 1:
            time.sleep(VALIDATION_DELAY)
        
        # Show active workers periodically
        if (i + 1) % 3 == 0:
            active_count = worker_manager.get_active_count()
            if active_count > 0:
                print(f"{Colors.CYAN}     Active workers: {worker_manager.get_compact_status()}{Colors.END}")
    
    # Wait for all workers to complete
    print(f"\n{Colors.BOLD}{Colors.BLUE}⏳ Waiting for all workers to complete...{Colors.END}")
    
    last_display = 0
    while True:
        time.sleep(2)
        worker_manager.cleanup_finished()
        active_count = worker_manager.get_active_count()
        
        if active_count == 0:
            break
        
        # Show status every 5 seconds
        if time.time() - last_display > 5:
            print(f"{Colors.BLUE}   Still working: {worker_manager.get_compact_status()}{Colors.END}")
            last_display = time.time()
    
    complete_batch(batch_id)
    
    # Final summary
    print(f"\n{Colors.BOLD}{Colors.GREEN}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.GREEN}   SINGLE MODE COMPLETE - STATISTICS{Colors.END}")
    print(f"{Colors.BOLD}{Colors.GREEN}{'='*60}{Colors.END}")
    
    summary = stats.get_summary()
    print(f"\n{Colors.BOLD}📊 Summary:{Colors.END}")
    print(f"  • Timestamps discovered: {summary['timestamps_discovered']}")
    print(f"  • New timestamps: {summary['timestamps_new']}")
    print(f"  • Duplicates skipped: {summary['timestamps_duplicate']}")
    print(f"  • Timestamps validated: {summary['timestamps_validated']}")
    print(f"  • Timestamps processed: {summary['timestamps_processed']}")
    print(f"  {Colors.YELLOW}• Timestamps skipped (timer): {summary['timestamps_skipped_timer']}{Colors.END}")
    print(f"  • API calls made: {summary['api_calls_made']}")
    print(f"  • Success rate: {summary['api_calls_succeeded']}/{summary['api_calls_made']} "
          f"({round(summary['api_calls_succeeded']/summary['api_calls_made']*100 if summary['api_calls_made']>0 else 0,1)}%)")
    print(f"  • Matches saved: {summary['matches_saved']}")
    print(f"  • Odds saved: {summary['odds_saved']}")
    print(f"  • Time elapsed: {summary['elapsed_seconds']} seconds")
    
    log_event("single_mode_end", f"processed: {summary['timestamps_processed']}")


# ============================================
# CONTINUOUS MODE SCAN (updated with worker display)
# ============================================
def run_continuous_mode():
    """Run continuous scanning with immediate processing"""
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   CONTINUOUS MODE - IMMEDIATE PROCESSING{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.YELLOW}⏰ Timer threshold: {MIN_TIME_REMAINING} seconds minimum{Colors.END}")
    print(f"{Colors.YELLOW}👥 Workers available:{Colors.END}")
    print(worker_manager.get_worker_status_display())
    print(f"{Colors.YELLOW}⏱️  Scan interval: {CONTINUOUS_SCAN_INTERVAL} seconds{Colors.END}")
    print(f"{Colors.YELLOW}🔄 Max empty scans before stop: {MAX_CONSECUTIVE_EMPTY_SCANS}{Colors.END}")
    
    session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    cycle_count = 0
    consecutive_empty_scans = 0
    
    log_event("continuous_mode_start", f"session_id: {session_id}")
    
    try:
        while True:
            cycle_count += 1
            batch_id = f"cont_{session_id}_cycle{cycle_count}"
            
            print(f"\n{Colors.BOLD}{Colors.BLUE}{'='*60}{Colors.END}")
            print(f"{Colors.BOLD}{Colors.BLUE}   CYCLE {cycle_count} STARTING{Colors.END}")
            print(f"{Colors.BOLD}{Colors.BLUE}{'='*60}{Colors.END}")
            
            stats.reset()
            cycle_start = datetime.now()
            
            # Step 1: Discover timestamps
            print(f"\n{Colors.BOLD}{Colors.BLUE}📅 Discovering timestamps...{Colors.END}")
            url = f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&level=3&platform={PLATFORM}&view={VIEW}&resource=virtuals"
            
            try:
                response = requests.get(url, headers=HEADERS, timeout=10)
                data = response.json()
                periods = data.get('data', {}).get('periods', [])
                
                all_timestamps = []
                for period in periods:
                    all_timestamps.append({
                        'timestamp': period.get('start_time'),
                        'round_id': period.get('round_id'),
                        'round_number': period.get('round_number'),
                        'season_id': period.get('season_id')
                    })
                
                stats.timestamps_discovered = len(all_timestamps)
                print(f"{Colors.GREEN}✓ Found {len(all_timestamps)} timestamps{Colors.END}")
                
                if not all_timestamps:
                    print(f"{Colors.YELLOW}⚠ No timestamps found in this cycle{Colors.END}")
                    consecutive_empty_scans += 1
                    
                    if consecutive_empty_scans >= MAX_CONSECUTIVE_EMPTY_SCANS:
                        print(f"{Colors.RED}❌ {MAX_CONSECUTIVE_EMPTY_SCANS} consecutive empty scans. Stopping.{Colors.END}")
                        log_event("continuous_mode_stop", f"empty_scans: {consecutive_empty_scans}")
                        break
                    
                    time.sleep(CONTINUOUS_SCAN_INTERVAL)
                    continue
                
                # Step 2: Filter out duplicates
                new_timestamps, duplicate_count = filter_new_timestamps(all_timestamps)
                stats.timestamps_new = len(new_timestamps)
                stats.timestamps_duplicate = duplicate_count
                
                print(f"{Colors.GREEN}✓ New timestamps: {len(new_timestamps)}{Colors.END}")
                if duplicate_count > 0:
                    print(f"{Colors.YELLOW}✓ Duplicates skipped: {duplicate_count}{Colors.END}")
                
                if not new_timestamps:
                    print(f"{Colors.YELLOW}⚠ No new timestamps in this cycle{Colors.END}")
                    consecutive_empty_scans += 1
                    
                    if consecutive_empty_scans >= MAX_CONSECUTIVE_EMPTY_SCANS:
                        print(f"{Colors.RED}❌ {MAX_CONSECUTIVE_EMPTY_SCANS} consecutive cycles with no new data. Stopping.{Colors.END}")
                        log_event("continuous_mode_stop", f"no_new_data_cycles: {consecutive_empty_scans}")
                        break
                    
                    # Log cycle
                    try:
                        conn = sqlite3.connect(TRACKING_DB)
                        cursor = conn.cursor()
                        cursor.execute('''
                            INSERT INTO continuous_mode_log 
                            (cycle_number, start_time, end_time, timestamps_found, new_timestamps, 
                             duplicates_skipped, processed_count, status)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ''', (cycle_count, cycle_start.isoformat(), datetime.now().isoformat(),
                              len(all_timestamps), 0, duplicate_count, 0, 'no_new_data'))
                        conn.commit()
                        conn.close()
                    except:
                        pass
                    
                    time.sleep(CONTINUOUS_SCAN_INTERVAL)
                    continue
                
                # Reset empty scan counter since we found new data
                consecutive_empty_scans = 0
                
                # Initialize timestamp records for new timestamps
                conn = sqlite3.connect('odibets_data.db')
                cursor = conn.cursor()
                now = datetime.now().isoformat()
                for ts in new_timestamps:
                    cursor.execute('''
                        INSERT OR IGNORE INTO timestamps 
                        (timestamp, round_id, round_number, season_id, first_seen, last_seen, processing_status)
                        VALUES (?, ?, ?, ?, ?, ?, 'pending')
                    ''', (ts['timestamp'], ts['round_id'], ts['round_number'], ts['season_id'], now, now))
                conn.commit()
                conn.close()
                
            except Exception as e:
                print(f"{Colors.RED}❌ Discovery error: {e}{Colors.END}")
                log_error("discovery", str(e))
                time.sleep(CONTINUOUS_SCAN_INTERVAL)
                continue
            
            # Step 3: Create batch record
            create_batch(batch_id, session_id, [ts['timestamp'] for ts in new_timestamps], 
                        [m['id'] for m in ALL_MARKETS], "continuous")
            
            # Step 4: Process each timestamp - IMMEDIATELY
            print(f"\n{Colors.BOLD}{Colors.BLUE}🔍 Validating and processing timestamps...{Colors.END}")
            
            for i, ts in enumerate(new_timestamps):
                print(f"{Colors.BLUE}  [{i+1}/{len(new_timestamps)}]{Colors.END}", end="")
                validate_and_process_timestamp(ts, session_id, batch_id, "continuous")
                
                if i < len(new_timestamps) - 1:
                    time.sleep(VALIDATION_DELAY)
                
                # Show active workers periodically
                if (i + 1) % 3 == 0:
                    active_count = worker_manager.get_active_count()
                    if active_count > 0:
                        print(f"{Colors.CYAN}     Active workers: {worker_manager.get_compact_status()}{Colors.END}")
            
            # Wait for cycle workers to complete
            print(f"\n{Colors.BOLD}{Colors.BLUE}⏳ Waiting for cycle workers to complete...{Colors.END}")
            
            wait_start = time.time()
            last_display = 0
            while True:
                time.sleep(2)
                worker_manager.cleanup_finished()
                active_count = worker_manager.get_active_count()
                
                if active_count == 0:
                    break
                
                # Don't wait too long in continuous mode
                if time.time() - wait_start > 300:  # 5 minute max wait
                    print(f"{Colors.YELLOW}   ⚠ Timeout waiting for workers, continuing...{Colors.END}")
                    break
                
                # Show status every 5 seconds
                if time.time() - last_display > 5:
                    print(f"{Colors.BLUE}   Still working: {worker_manager.get_compact_status()}{Colors.END}")
                    last_display = time.time()
            
            complete_batch(batch_id)
            
            # Log cycle completion
            try:
                conn = sqlite3.connect(TRACKING_DB)
                cursor = conn.cursor()
                cursor.execute('''
                    INSERT INTO continuous_mode_log 
                    (cycle_number, start_time, end_time, timestamps_found, new_timestamps, 
                     duplicates_skipped, processed_count, status)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ''', (cycle_count, cycle_start.isoformat(), datetime.now().isoformat(),
                      len(all_timestamps), len(new_timestamps), duplicate_count, 
                      stats.timestamps_processed, 'completed'))
                conn.commit()
                conn.close()
            except:
                pass
            
            # Cycle summary
            summary = stats.get_summary()
            print(f"\n{Colors.BOLD}{Colors.GREEN}✓ Cycle {cycle_count} completed{Colors.END}")
            print(f"  • New timestamps: {summary['timestamps_new']}")
            print(f"  • Duplicates skipped: {summary['timestamps_duplicate']}")
            print(f"  • Processed: {summary['timestamps_processed']}")
            print(f"  • Timer skips: {summary['timestamps_skipped_timer']}")
            print(f"  • API calls: {summary['api_calls_made']}")
            print(f"  • Matches saved: {summary['matches_saved']}")
            print(f"  • Odds saved: {summary['odds_saved']}")
            
            print(f"\n{Colors.YELLOW}⏳ Waiting {CONTINUOUS_SCAN_INTERVAL} seconds until next cycle...{Colors.END}")
            time.sleep(CONTINUOUS_SCAN_INTERVAL)
            
    except KeyboardInterrupt:
        print(f"\n\n{Colors.YELLOW}🛑 Continuous mode stopped by user{Colors.END}")
        log_event("continuous_mode_stop", "user_interrupt")
    except Exception as e:
        print(f"\n{Colors.RED}❌ Continuous mode error: {e}{Colors.END}")
        log_error("continuous_mode", str(e))
    finally:
        worker_manager.shutdown()


# ============================================
# UPDATED VIEW FUNCTIONS with worker names
# ============================================
def show_timer_logs(limit: int = 20):
    """Show recent timer check logs"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT timestamp, check_time, seconds_remaining, should_process, action_taken
            FROM timer_log
            ORDER BY check_time DESC
            LIMIT ?
        ''', (limit,))
        
        logs = cursor.fetchall()
        conn.close()
        
        if logs:
            print(f"\n{Colors.BOLD}{Colors.BLUE}⏰ RECENT TIMER CHECKS{Colors.END}")
            print(f"{'─'*70}")
            for ts, check_time, seconds, should, action in logs:
                timer_emoji = get_timestamp_status_emoji(seconds)
                action_color = Colors.GREEN if action == 'process' else Colors.YELLOW
                print(f"  {timer_emoji} {ts}")
                print(f"     Checked: {check_time}, Seconds: {seconds}, Action: {action_color}{action}{Colors.END}")
        else:
            print(f"{Colors.YELLOW}No timer logs yet{Colors.END}")
            
    except Exception as e:
        print(f"{Colors.RED}Error reading timer logs: {e}{Colors.END}")


def show_collection_history(limit: int = 10):
    """Show recent collection history with worker names"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT timestamp, collection_time, mode, worker_id, worker_name, matches_collected, odds_collected
            FROM collection_history
            ORDER BY collection_time DESC
            LIMIT ?
        ''', (limit,))
        
        history = cursor.fetchall()
        conn.close()
        
        if history:
            print(f"\n{Colors.BOLD}{Colors.BLUE}📚 RECENT COLLECTIONS{Colors.END}")
            print(f"{'─'*70}")
            for ts, col_time, mode, worker_id, worker_name, matches, odds in history:
                mode_color = Colors.GREEN if mode == 'continuous' else Colors.BLUE
                worker_display = f"{worker_name} (W{worker_id})" if worker_name else f"Worker {worker_id}"
                print(f"  📅 {ts}")
                print(f"     Collected: {col_time}, Mode: {mode_color}{mode}{Colors.END}")
                print(f"     Worker: {worker_display}")
                print(f"     Matches: {matches}, Odds: {odds}")
        else:
            print(f"{Colors.YELLOW}No collection history yet{Colors.END}")
            
    except Exception as e:
        print(f"{Colors.RED}Error reading collection history: {e}{Colors.END}")


def show_worker_stats():
    """Show worker statistics with names"""
    try:
        conn = sqlite3.connect(TRACKING_DB)
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT worker_id, worker_name, COUNT(*) as timestamps, 
                   SUM(api_calls_made) as api_calls,
                   SUM(matches_saved) as matches, SUM(odds_saved) as odds
            FROM worker_stats
            GROUP BY worker_id, worker_name
            ORDER BY worker_id
        ''')
        
        stats = cursor.fetchall()
        conn.close()
        
        if stats:
            print(f"\n{Colors.BOLD}{Colors.BLUE}👥 WORKER STATISTICS{Colors.END}")
            print(f"{'─'*50}")
            for worker_id, worker_name, ts, api, matches, odds in stats:
                print(f"  {worker_name} (Worker {worker_id}):")
                print(f"    Timestamps: {ts}, API calls: {api}")
                print(f"    Matches: {matches}, Odds: {odds}")
        else:
            print(f"{Colors.YELLOW}No worker stats yet{Colors.END}")
            
    except Exception as e:
        print(f"{Colors.RED}Error reading worker stats: {e}{Colors.END}")


def show_continuous_mode_logs(limit: int = 10):
    """Show continuous mode cycle logs"""
    try:
        conn = sqlite3.connect(TRACKING_DB)
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT cycle_number, start_time, end_time, timestamps_found, new_timestamps,
                   duplicates_skipped, processed_count, status
            FROM continuous_mode_log
            ORDER BY cycle_number DESC
            LIMIT ?
        ''', (limit,))
        
        logs = cursor.fetchall()
        conn.close()
        
        if logs:
            print(f"\n{Colors.BOLD}{Colors.BLUE}🔄 CONTINUOUS MODE CYCLES{Colors.END}")
            print(f"{'─'*70}")
            for cycle, start, end, found, new, dup, proc, status in logs:
                status_color = Colors.GREEN if status == 'completed' else Colors.YELLOW
                print(f"  Cycle {cycle}: {status_color}{status}{Colors.END}")
                print(f"     Start: {start}, End: {end}")
                print(f"     Found: {found} timestamps, New: {new}, Duplicates: {dup}")
                print(f"     Processed: {proc}")
    except Exception as e:
        print(f"{Colors.RED}Error reading continuous mode logs: {e}{Colors.END}")


def show_database_stats():
    """Show summary of database statistics"""
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    
    cursor.execute('''
        SELECT match_state, COUNT(*) as count 
        FROM matches 
        GROUP BY match_state
    ''')
    state_counts = cursor.fetchall()
    
    cursor.execute('SELECT COUNT(*) FROM matches')
    total_matches = cursor.fetchone()[0]
    
    cursor.execute('SELECT COUNT(*) FROM odds')
    total_odds = cursor.fetchone()[0]
    
    cursor.execute('SELECT COUNT(DISTINCT parent_match_id) FROM odds')
    matches_with_odds = cursor.fetchone()[0]
    
    cursor.execute('SELECT COUNT(*) FROM timestamps')
    total_timestamps = cursor.fetchone()[0]
    
    cursor.execute('SELECT COUNT(*) FROM timestamps WHERE collection_count > 0')
    collected_timestamps = cursor.fetchone()[0]
    
    cursor.execute('SELECT COUNT(*) FROM collection_history')
    total_collections = cursor.fetchone()[0]
    
    cursor.execute('SELECT COUNT(DISTINCT worker_id) FROM collection_history WHERE worker_id IS NOT NULL')
    active_workers = cursor.fetchone()[0]
    
    conn.close()
    
    print(f"\n{Colors.BOLD}{Colors.BLUE}📊 DATABASE STATISTICS{Colors.END}")
    print(f"{'─'*50}")
    print(f"Total timestamps in DB: {total_timestamps}")
    print(f"Collected timestamps: {collected_timestamps}")
    print(f"Total collection events: {total_collections}")
    print(f"Active workers seen: {active_workers}")
    print(f"Total matches: {total_matches}")
    print(f"Total odds records: {total_odds}")
    print(f"Matches with odds: {matches_with_odds}")
    
    if state_counts:
        print(f"\n{Colors.BOLD}Match State Distribution:{Colors.END}")
        for state, count in state_counts:
            percentage = (count / total_matches) * 100 if total_matches > 0 else 0
            bar = "█" * int(percentage / 5)
            print(f"  {state}: {count} ({percentage:.1f}%) {bar}")


def show_process_tracking():
    """Show process tracking information with worker names"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}📊 PROCESS TRACKING{Colors.END}")
    print(f"{'─'*50}")
    
    # Show active workers
    worker_manager.cleanup_finished()
    active_count = worker_manager.get_active_count()
    
    if active_count > 0:
        print(f"{Colors.GREEN}🟢 Active workers:{Colors.END}")
        print(worker_manager.get_worker_status_display())
    else:
        print(f"{Colors.YELLOW}⚪ No active workers{Colors.END}")
    
    # Show recent logs
    try:
        conn = sqlite3.connect(TRACKING_DB)
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT timestamp, event_type, details FROM process_log 
            ORDER BY timestamp DESC LIMIT 10
        ''')
        logs = cursor.fetchall()
        
        if logs:
            print(f"\n{Colors.BOLD}Recent Events:{Colors.END}")
            for ts, event, details in logs:
                print(f"  • {ts} - {event}: {details}")
        
        cursor.execute('''
            SELECT error_type, COUNT(*) as count, MAX(timestamp) as last, worker_id, worker_name
            FROM errors WHERE recovered = 0
            GROUP BY error_type, worker_id
            ORDER BY last DESC
            LIMIT 5
        ''')
        errors = cursor.fetchall()
        
        if errors:
            print(f"\n{Colors.BOLD}{Colors.RED}Recent Errors:{Colors.END}")
            for err_type, count, last, worker_id, worker_name in errors:
                worker_info = f" by {worker_name} (W{worker_id})" if worker_name else f" by Worker {worker_id}"
                print(f"  • {err_type}{worker_info}: {count} occurrences (last: {last})")
        
        conn.close()
    except Exception as e:
        print(f"{Colors.RED}Error reading tracking data: {e}{Colors.END}")
    
    # Show recent batches
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT id, created_at, timestamp_count, market_count, 
                   completed_tasks, failed_tasks, skipped_timer_tasks, 
                   duplicate_skipped, status, mode
            FROM batches ORDER BY created_at DESC LIMIT 5
        ''')
        batches = cursor.fetchall()
        
        if batches:
            print(f"\n{Colors.BOLD}Recent Batches:{Colors.END}")
            for batch in batches:
                status_color = Colors.GREEN if batch[8] == 'completed' else Colors.YELLOW
                mode_color = Colors.BLUE if batch[9] == 'single' else Colors.GREEN
                print(f"  • {status_color}{batch[0]}{Colors.END} ({mode_color}{batch[9]}{Colors.END})")
                print(f"    Created: {batch[1]}, Timestamps: {batch[2]}, Markets: {batch[3]}")
                print(f"    Progress: {batch[4]}/{batch[2]*batch[3]} completed, {batch[5]} failed")
                if batch[6] > 0:
                    print(f"    {Colors.YELLOW}    Timer skips: {batch[6]}{Colors.END}")
                if batch[7] > 0:
                    print(f"    {Colors.YELLOW}    Duplicate skips: {batch[7]}{Colors.END}")
        
        conn.close()
    except Exception as e:
        print(f"{Colors.RED}Error reading batch data: {e}{Colors.END}")


# ============================================
# MAIN MENU
# ============================================
def main():
    global MIN_TIME_REMAINING, CONTINUOUS_SCAN_INTERVAL, MAX_CONSECUTIVE_EMPTY_SCANS, MAX_WORKERS, worker_manager
    
    print(f"\n{Colors.BOLD}{Colors.HEADER}📊 ODIBETS ENHANCED SCANNER v5.2{Colors.END}")
    print(f"{Colors.BOLD}{Colors.BLUE}{'='*60}{Colors.END}")
    print(f"{Colors.GREEN}✅ Features:{Colors.END}")
    print(f"{Colors.GREEN}  • SMART WORKER NAMING - Each worker has a unique personality{Colors.END}")
    print(f"{Colors.GREEN}  • IMMEDIATE PROCESSING - Each timestamp starts right after validation{Colors.END}")
    print(f"{Colors.GREEN}  • Duplicate detection (only new timestamps){Colors.END}")
    print(f"{Colors.GREEN}  • Single mode for one-time scans{Colors.END}")
    print(f"{Colors.GREEN}  • Continuous mode with smart duplicate checking{Colors.END}")
    print(f"{Colors.GREEN}  • Timer checking (<{MIN_TIME_REMAINING}s skips){Colors.END}")
    print(f"{Colors.GREEN}  • Concurrent workers (up to {MAX_WORKERS}){Colors.END}")
    print(f"{Colors.GREEN}  • Real-time database saving{Colors.END}")
    print(f"{Colors.GREEN}  • Comprehensive process tracking{Colors.END}")
    
    setup_databases()
    
    while True:
        print(f"\n{Colors.BOLD}{Colors.BLUE}Options:{Colors.END}")
        print("1. Run single mode scan (one-time, immediate processing)")
        print("2. Run continuous mode scan (keeps running, immediate processing)")
        print("3. Show process tracking")
        print("4. View database stats")
        print("5. View timer logs")
        print("6. View collection history")
        print("7. View worker stats")
        print("8. View continuous mode logs")
        print("9. Change settings")
        print("10. Exit")
        
        choice = input(f"\n{Colors.BOLD}Choice (1-10): {Colors.END}").strip()
        
        if choice == "1":
            run_single_mode()
        elif choice == "2":
            run_continuous_mode()
        elif choice == "3":
            show_process_tracking()
        elif choice == "4":
            show_database_stats()
        elif choice == "5":
            show_timer_logs()
        elif choice == "6":
            show_collection_history()
        elif choice == "7":
            show_worker_stats()
        elif choice == "8":
            show_continuous_mode_logs()
        elif choice == "9":
            print(f"\n{Colors.BOLD}{Colors.BLUE}Settings:{Colors.END}")
            print(f"1. Timer threshold (current: {MIN_TIME_REMAINING}s)")
            print(f"2. Continuous scan interval (current: {CONTINUOUS_SCAN_INTERVAL}s)")
            print(f"3. Max empty scans (current: {MAX_CONSECUTIVE_EMPTY_SCANS})")
            print(f"4. Max workers (current: {MAX_WORKERS})")
            
            setting = input("Choose setting to change (1-4): ").strip()
            
            if setting == "1":
                new_val = input(f"Enter new timer threshold (1-120): ").strip()
                if new_val.isdigit() and 1 <= int(new_val) <= 120:
                    MIN_TIME_REMAINING = int(new_val)
                    print(f"{Colors.GREEN}✓ Timer threshold updated{Colors.END}")
            elif setting == "2":
                new_val = input(f"Enter new scan interval in seconds (10-600): ").strip()
                if new_val.isdigit() and 10 <= int(new_val) <= 600:
                    CONTINUOUS_SCAN_INTERVAL = int(new_val)
                    print(f"{Colors.GREEN}✓ Scan interval updated{Colors.END}")
            elif setting == "3":
                new_val = input(f"Enter max empty scans (1-20): ").strip()
                if new_val.isdigit() and 1 <= int(new_val) <= 20:
                    MAX_CONSECUTIVE_EMPTY_SCANS = int(new_val)
                    print(f"{Colors.GREEN}✓ Max empty scans updated{Colors.END}")
            elif setting == "4":
                new_val = input(f"Enter max workers (1-8): ").strip()
                if new_val.isdigit() and 1 <= int(new_val) <= 8:
                    MAX_WORKERS = int(new_val)
                    worker_manager.shutdown()
                    worker_manager = WorkerManager(max_workers=MAX_WORKERS)
                    print(f"{Colors.GREEN}✓ Max workers updated{Colors.END}")
        elif choice == "10":
            print(f"{Colors.GREEN}Shutting down workers...{Colors.END}")
            worker_manager.shutdown()
            print(f"{Colors.GREEN}Goodbye!{Colors.END}")
            sys.exit(0)
        else:
            print(f"{Colors.RED}Invalid choice{Colors.END}")


if __name__ == "__main__":
    main()