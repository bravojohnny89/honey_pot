#!/usr/bin/env python3
"""
ODIBETS AUTOMATED SCANNER - FIXED VERSION
Now properly processes each timestamp+market combination only once per session
"""

import requests
import json
import time
import sqlite3
from datetime import datetime, timedelta
from collections import deque
import sys
from typing import List, Dict, Any, Optional, Set, Tuple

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
REQUEST_DELAY = 1     # Seconds between API calls (be polite)
COMPETITION_ID = "1"
VIEW = "odileague"
PLATFORM = "desktop"
LEVEL = "4"  # Detail level for odds

# Colors for terminal output
class Colors:
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    RED = '\033[91m'
    BOLD = '\033[1m'
    END = '\033[0m'


# ============================================
# DATABASE SETUP
# ============================================
def setup_database():
    """Create database and tables if they don't exist"""
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    
    # Table for discovered timestamps
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS timestamps (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT UNIQUE,
            round_id TEXT,
            round_number TEXT,
            season_id TEXT,
            first_seen TIMESTAMP,
            last_seen TIMESTAMP
        )
    ''')
    
    # Table for API responses
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS api_responses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            market_id TEXT,
            request_url TEXT,
            response_json TEXT,
            fetched_at TIMESTAMP,
            status_code INTEGER,
            UNIQUE(timestamp, market_id)
        )
    ''')
    
    # Table for matches data (parsed)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS matches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            parent_match_id TEXT UNIQUE,
            home_team TEXT,
            away_team TEXT,
            start_time TEXT,
            round_id TEXT,
            season_id TEXT,
            first_seen TIMESTAMP
        )
    ''')
    
    # Table for odds data (parsed)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS odds (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            parent_match_id TEXT,
            market_id TEXT,
            outcome_name TEXT,
            odd_value TEXT,
            fetched_at TIMESTAMP
        )
    ''')
    
    # NEW TABLE: Track completed tasks within a session
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS session_tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT,
            timestamp TEXT,
            market_id TEXT,
            completed_at TIMESTAMP,
            UNIQUE(session_id, timestamp, market_id)
        )
    ''')
    
    conn.commit()
    conn.close()
    print(f"{Colors.GREEN}✓ Database initialized{Colors.END}")


# ============================================
# TIMESTAMP DISCOVERY
# ============================================
def discover_timestamps() -> List[Dict[str, str]]:
    """
    Fetch available timestamps from API
    Returns list of timestamp objects with round info
    """
    print(f"{Colors.BLUE}🔍 Discovering available timestamps...{Colors.END}")
    
    # Make a generic call to get periods
    url = f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&level=3&platform={PLATFORM}&view={VIEW}&resource=virtuals"
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        if response.status_code != 200:
            print(f"{Colors.RED}❌ Failed to discover timestamps: {response.status_code}{Colors.END}")
            return []
        
        data = response.json()
        periods = data.get('data', {}).get('periods', [])
        
        timestamps = []
        for period in periods:
            timestamps.append({
                'timestamp': period.get('start_time'),
                'round_id': period.get('round_id'),
                'round_number': period.get('round_number'),
                'season_id': period.get('season_id')
            })
        
        print(f"{Colors.GREEN}✓ Found {len(timestamps)} timestamps{Colors.END}")
        
        # Show sample timestamps
        for i, ts in enumerate(timestamps[:5]):
            print(f"  {i+1}. {ts['timestamp']} (Round {ts['round_number']})")
        if len(timestamps) > 5:
            print(f"  ... and {len(timestamps)-5} more")
        
        return timestamps
        
    except Exception as e:
        print(f"{Colors.RED}❌ Error discovering timestamps: {e}{Colors.END}")
        return []


def save_timestamps_to_db(timestamps: List[Dict[str, str]]):
    """Save discovered timestamps to database"""
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    now = datetime.now().isoformat()
    
    new_count = 0
    for ts in timestamps:
        try:
            cursor.execute('''
                INSERT OR IGNORE INTO timestamps 
                (timestamp, round_id, round_number, season_id, first_seen, last_seen)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (
                ts['timestamp'], 
                ts['round_id'], 
                ts['round_number'], 
                ts['season_id'],
                now,
                now
            ))
            if cursor.rowcount > 0:
                new_count += 1
            
            # Update last_seen for existing
            cursor.execute('''
                UPDATE timestamps SET last_seen = ? WHERE timestamp = ?
            ''', (now, ts['timestamp']))
            
        except Exception as e:
            print(f"{Colors.RED}Error saving timestamp {ts['timestamp']}: {e}{Colors.END}")
    
    conn.commit()
    conn.close()
    print(f"{Colors.GREEN}✓ Saved {new_count} new timestamps, updated {len(timestamps)-new_count} existing{Colors.END}")


# ============================================
# TASK QUEUE MANAGEMENT - FIXED VERSION
# ============================================
def build_task_queue(timestamps: List[Dict[str, str]], session_id: str) -> deque:
    """
    Build a queue of (timestamp, market_id) tasks
    ONLY includes tasks not yet completed in this session
    """
    queue = deque()
    
    # Get already completed tasks for this session from database
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    
    # Create a set of completed (timestamp, market_id) for quick lookup
    cursor.execute('''
        SELECT timestamp, market_id FROM session_tasks 
        WHERE session_id = ?
    ''', (session_id,))
    
    completed_tasks = set()
    for row in cursor.fetchall():
        completed_tasks.add((row[0], row[1]))
    
    # Build queue with tasks not yet completed
    skipped_count = 0
    for ts in timestamps:
        timestamp = ts['timestamp']
        
        for market in ALL_MARKETS:
            market_id = market['id']
            task_key = (timestamp, market_id)
            
            if task_key in completed_tasks:
                skipped_count += 1
                continue  # Skip if already done in this session
            
            # Add to queue
            queue.append((timestamp, market_id, market['name']))
    
    conn.close()
    
    print(f"{Colors.BLUE}📋 Queue built: {len(queue)} new tasks, {skipped_count} already completed{Colors.END}")
    return queue


def mark_task_completed(session_id: str, timestamp: str, market_id: str):
    """Mark a task as completed in the current session"""
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    
    cursor.execute('''
        INSERT OR IGNORE INTO session_tasks
        (session_id, timestamp, market_id, completed_at)
        VALUES (?, ?, ?, ?)
    ''', (session_id, timestamp, market_id, datetime.now().isoformat()))
    
    conn.commit()
    conn.close()


def clear_old_sessions(hours: int = 24):
    """Clear session data older than specified hours"""
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    
    cutoff = (datetime.now() - timedelta(hours=hours)).isoformat()
    cursor.execute('''
        DELETE FROM session_tasks WHERE completed_at < ?
    ''', (cutoff,))
    
    deleted = cursor.rowcount
    conn.commit()
    conn.close()
    
    if deleted > 0:
        print(f"{Colors.YELLOW}🧹 Cleaned up {deleted} old session records{Colors.END}")


# ============================================
# API CALL EXECUTION
# ============================================
def fetch_market_data(timestamp: str, market_id: str) -> Optional[Dict]:
    """
    Fetch data for specific timestamp and market
    """
    # Format timestamp for URL (replace space with +)
    formatted_ts = timestamp.replace(' ', '+')
    
    url = (f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&period={formatted_ts}"
           f"&sub_type_id={market_id}&level={LEVEL}&platform={PLATFORM}"
           f"&view={VIEW}&auto=false&resource=virtuals")
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        
        # Save to database
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT OR REPLACE INTO api_responses
            (timestamp, market_id, request_url, response_json, fetched_at, status_code)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (
            timestamp,
            market_id,
            url,
            json.dumps(response.json() if response.status_code == 200 else {}),
            datetime.now().isoformat(),
            response.status_code
        ))
        
        conn.commit()
        conn.close()
        
        if response.status_code == 200:
            # Also parse and save match/odds data
            parse_and_save_match_data(response.json(), timestamp, market_id)
            return response.json()
        else:
            print(f"{Colors.RED}  ⚠ Status {response.status_code}{Colors.END}")
            return None
            
    except Exception as e:
        print(f"{Colors.RED}  ⚠ Error: {e}{Colors.END}")
        return None


def parse_and_save_match_data(api_response: Dict, timestamp: str, market_id: str):
    """Parse matches and odds from API response and save to database"""
    try:
        matches = api_response.get('data', {}).get('matches', [])
        if not matches:
            return
        
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        now = datetime.now().isoformat()
        
        for match in matches:
            parent_match_id = match.get('parent_match_id')
            home_team = match.get('home_team')
            away_team = match.get('away_team')
            start_time = match.get('start_time')
            round_id = match.get('round_id')
            season_id = match.get('season_id')
            
            # Save match
            cursor.execute('''
                INSERT OR IGNORE INTO matches
                (parent_match_id, home_team, away_team, start_time, round_id, season_id, first_seen)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (parent_match_id, home_team, away_team, start_time, round_id, season_id, now))
            
            # Save odds if available
            markets = match.get('markets', [])
            for market in markets:
                mkt_id = market.get('sub_type_id')
                outcomes = market.get('outcomes', [])
                
                for outcome in outcomes:
                    outcome_name = outcome.get('outcome_name')
                    odd_value = outcome.get('odd_value')
                    
                    if outcome_name and odd_value:
                        cursor.execute('''
                            INSERT INTO odds
                            (parent_match_id, market_id, outcome_name, odd_value, fetched_at)
                            VALUES (?, ?, ?, ?, ?)
                        ''', (parent_match_id, mkt_id, outcome_name, odd_value, now))
        
        conn.commit()
        conn.close()
        
    except Exception as e:
        print(f"{Colors.RED}Error parsing match data: {e}{Colors.END}")


# ============================================
# QUEUE PROCESSOR - FIXED VERSION
# ============================================
def process_queue(queue: deque, session_id: str):
    """
    Process items from queue exactly once
    Returns number of tasks processed
    """
    if not queue:
        print(f"{Colors.YELLOW}📭 Queue is empty - nothing to process{Colors.END}")
        return 0
    
    total = len(queue)
    processed = 0
    successful = 0
    failed = 0
    
    print(f"{Colors.BOLD}{Colors.BLUE}🔄 Processing {total} tasks...{Colors.END}")
    
    while queue:
        timestamp, market_id, market_name = queue.popleft()
        
        print(f"{Colors.YELLOW}  📡 [{processed+1}/{total}] {timestamp} | {market_name}{Colors.END}")
        
        # Make the API call
        result = fetch_market_data(timestamp, market_id)
        
        if result:
            successful += 1
            print(f"{Colors.GREEN}    ✓ Success{Colors.END}")
        else:
            failed += 1
            print(f"{Colors.RED}    ✗ Failed{Colors.END}")
        
        # Mark as completed regardless of success/failure
        # (so we don't retry failed ones in this session)
        mark_task_completed(session_id, timestamp, market_id)
        
        processed += 1
        
        # Be polite to the API
        if queue:
            time.sleep(REQUEST_DELAY)
    
    print(f"{Colors.GREEN}✓ Completed: {processed} total | ✅ {successful} successful | ❌ {failed} failed{Colors.END}")
    return processed


# ============================================
# ONE-TIME SCAN MODE - FIXED VERSION
# ============================================
def run_one_time_scan():
    """
    Run a single scan cycle - processes each timestamp+market exactly once
    """
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   ODIBETS AUTOMATED SCANNER - ONE-TIME MODE{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    
    # Generate unique session ID for this run
    session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    print(f"{Colors.BLUE}📋 Session ID: {session_id}{Colors.END}")
    
    # Clean up old session data
    clear_old_sessions()
    
    # Step 1: Discover timestamps
    timestamps = discover_timestamps()
    if not timestamps:
        print(f"{Colors.RED}❌ No timestamps found - cannot proceed{Colors.END}")
        return
    
    # Step 2: Save timestamps to database
    save_timestamps_to_db(timestamps)
    
    # Step 3: Build task queue (only new tasks for this session)
    task_queue = build_task_queue(timestamps, session_id)
    
    # Step 4: Process queue
    if task_queue:
        processed = process_queue(task_queue, session_id)
        print(f"{Colors.GREEN}✓ One-time scan completed: {processed} requests made{Colors.END}")
    else:
        print(f"{Colors.YELLOW}⚠ No new tasks to process - all timestamp+market combinations already done in this session{Colors.END}")
    
    # Step 5: Show database stats
    show_database_stats()


# ============================================
# CONTINUOUS MODE - FIXED VERSION
# ============================================
def run_continuous_mode(scan_interval: int = 60):
    """
    Run continuous scanning - each cycle processes only NEW tasks
    """
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   ODIBETS AUTOMATED SCANNER - CONTINUOUS MODE{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    
    print(f"\n{Colors.BOLD}📊 Settings:{Colors.END}")
    print(f"  • Markets to scan: {len(ALL_MARKETS)}")
    print(f"  • Scan interval: {scan_interval} seconds")
    print(f"  • Request delay: {REQUEST_DELAY} seconds")
    print(f"  • Database: odibets_data.db")
    
    cycle_count = 0
    
    try:
        while True:
            cycle_count += 1
            # Generate new session ID for each cycle
            session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
            
            print(f"\n{Colors.BOLD}{Colors.BLUE}🔄 CYCLE {cycle_count} STARTING (Session: {session_id}){Colors.END}")
            print(f"{Colors.BLUE}{'─'*40}{Colors.END}")
            
            # Step 1: Discover timestamps
            timestamps = discover_timestamps()
            if not timestamps:
                print(f"{Colors.YELLOW}⚠ No timestamps found, waiting for next cycle...{Colors.END}")
                time.sleep(scan_interval)
                continue
            
            # Step 2: Save timestamps
            save_timestamps_to_db(timestamps)
            
            # Step 3: Build task queue for this cycle (only new tasks)
            task_queue = build_task_queue(timestamps, session_id)
            
            # Step 4: Process if there are tasks
            if task_queue:
                processed = process_queue(task_queue, session_id)
                print(f"{Colors.GREEN}✓ Cycle {cycle_count} completed: {processed} requests{Colors.END}")
            else:
                print(f"{Colors.YELLOW}⚠ No new tasks in this cycle{Colors.END}")
            
            # Step 5: Show stats
            show_database_stats()
            
            # Step 6: Wait for next cycle
            print(f"\n{Colors.YELLOW}⏳ Waiting {scan_interval} seconds until next cycle...{Colors.END}")
            print(f"{Colors.BLUE}{'='*60}{Colors.END}")
            
            # Countdown with progress indicator
            for i in range(scan_interval, 0, -10):
                if i % 60 == 0:
                    mins = i // 60
                    print(f"  Next scan in {mins} minute{'s' if mins > 1 else ''}...")
                time.sleep(10)
            
    except KeyboardInterrupt:
        print(f"\n\n{Colors.YELLOW}🛑 Scanner stopped by user{Colors.END}")
        show_database_stats()
        print(f"{Colors.GREEN}📊 Data saved in odibets_data.db{Colors.END}")
        sys.exit(0)


# ============================================
# DATABASE STATS
# ============================================
def show_database_stats():
    """Show current database statistics"""
    conn = sqlite3.connect('odibets_data.db')
    cursor = conn.cursor()
    
    cursor.execute("SELECT COUNT(*) FROM timestamps")
    ts_count = cursor.fetchone()[0]
    
    cursor.execute("SELECT COUNT(*) FROM api_responses")
    resp_count = cursor.fetchone()[0]
    
    cursor.execute("SELECT COUNT(*) FROM matches")
    match_count = cursor.fetchone()[0]
    
    cursor.execute("SELECT COUNT(*) FROM odds")
    odds_count = cursor.fetchone()[0]
    
    cursor.execute("SELECT COUNT(*) FROM session_tasks")
    session_count = cursor.fetchone()[0]
    
    conn.close()
    
    print(f"\n{Colors.BOLD}{Colors.GREEN}📊 DATABASE STATISTICS:{Colors.END}")
    print(f"  • Timestamps discovered: {ts_count}")
    print(f"  • API responses stored: {resp_count}")
    print(f"  • Unique matches: {match_count}")
    print(f"  • Odds records: {odds_count}")
    print(f"  • Session tasks tracked: {session_count}")


# ============================================
# EXPORT FUNCTIONS
# ============================================
def export_to_csv():
    """Export database tables to CSV files"""
    try:
        import pandas as pd
        
        conn = sqlite3.connect('odibets_data.db')
        
        # Export timestamps
        df_ts = pd.read_sql_query("SELECT * FROM timestamps ORDER BY timestamp", conn)
        df_ts.to_csv('export_timestamps.csv', index=False)
        print(f"{Colors.GREEN}✓ Exported {len(df_ts)} timestamps to export_timestamps.csv{Colors.END}")
        
        # Export matches
        df_m = pd.read_sql_query("SELECT * FROM matches ORDER BY start_time", conn)
        df_m.to_csv('export_matches.csv', index=False)
        print(f"{Colors.GREEN}✓ Exported {len(df_m)} matches to export_matches.csv{Colors.END}")
        
        # Export odds
        df_o = pd.read_sql_query("SELECT * FROM odds ORDER BY fetched_at DESC", conn)
        df_o.to_csv('export_odds.csv', index=False)
        print(f"{Colors.GREEN}✓ Exported {len(df_o)} odds records to export_odds.csv{Colors.END}")
        
        conn.close()
        
    except ImportError:
        print(f"{Colors.RED}❌ pandas not installed. Run: pip install pandas{Colors.END}")
    except Exception as e:
        print(f"{Colors.RED}❌ Export error: {e}{Colors.END}")


# ============================================
# MAIN MENU
# ============================================
def main():
    """Main menu"""
    print(f"\n{Colors.BOLD}{Colors.HEADER}📊 ODIBETS AUTOMATED SCANNER - FIXED VERSION{Colors.END}")
    print(f"{Colors.BOLD}{Colors.BLUE}{'='*60}{Colors.END}")
    
    # Initialize database
    setup_database()
    
    while True:
        print(f"\n{Colors.BOLD}{Colors.BLUE}Choose mode:{Colors.END}")
        print("1. One-time scan (process each timestamp+market exactly once)")
        print("2. Continuous mode (scan every 60 seconds, only new tasks each cycle)")
        print("3. Export data to CSV")
        print("4. Show database stats")
        print("5. Clear old session data")
        print("6. Exit")
        
        choice = input(f"\n{Colors.BOLD}Enter choice (1-6): {Colors.END}").strip()
        
        if choice == "1":
            run_one_time_scan()
        elif choice == "2":
            try:
                interval = input("Enter scan interval in seconds (default 60): ").strip()
                interval = int(interval) if interval else 60
                run_continuous_mode(interval)
            except ValueError:
                print(f"{Colors.RED}❌ Invalid number, using 60 seconds{Colors.END}")
                run_continuous_mode(60)
        elif choice == "3":
            export_to_csv()
        elif choice == "4":
            show_database_stats()
        elif choice == "5":
            hours = input("Clear sessions older than how many hours? (default 24): ").strip()
            hours = int(hours) if hours else 24
            clear_old_sessions(hours)
        elif choice == "6":
            print(f"{Colors.GREEN}Goodbye!{Colors.END}")
            sys.exit(0)
        else:
            print(f"{Colors.RED}❌ Invalid choice, please enter 1-6{Colors.END}")


if __name__ == "__main__":
    main()