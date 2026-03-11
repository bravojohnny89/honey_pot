import requests
import time
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set, Any
import logging
from cachetools import TTLCache
from dataclasses import dataclass, asdict, field
import os
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import signal
import sys
import threading
import sqlite3
from contextlib import contextmanager
import hashlib
import shutil
from pathlib import Path

# Configure logging with UTF-8 encoding for file handler and safe console output
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('virtual_odds_scraper.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class MatchData:
    """Data class to store match information and odds"""
    match_id: str
    round_id: str
    home_team: str
    away_team: str
    start_time: str
    end_time: str
    competition_id: str
    odds: Dict[str, any]  # Key is market name, value is market data
    timestamp_captured: str
    data_hash: str = field(init=False)  # For detecting duplicates
    
    def __post_init__(self):
        """Generate a hash for duplicate detection"""
        hash_str = f"{self.match_id}_{self.start_time}_{self.timestamp_captured}"
        self.data_hash = hashlib.md5(hash_str.encode()).hexdigest()


class StorageManager:
    """
    Manages a deeply nested directory structure for storing scraped data.
    Structure: base_dir/mode_name/session_YYYYMMDD_HHMMSS/timestamp_YYYY-MM-DD_HH-MM-SS/
              match_HOMEvsAWAY_TIMESTAMP/market_NAME.json
    """
    
    # Mode display names mapping
    MODE_NAMES = {
        'single_all': 'single_mode_all_timestamps',
        'testing_single': 'testing_single_mode',
        'continuous_prod': 'production_continuous_mode',
        'continuous_test': 'testing_continuous_mode',
        'timetesting': 'time_testing_mode'
    }
    
    def __init__(self, base_dir: str = "scraped_data"):
        """
        Initialize storage manager
        
        Args:
            base_dir: Base directory for all scraped data
        """
        self.base_dir = Path(base_dir)
        self.current_mode_dir = None
        self.current_session_dir = None
        self.current_session_id = None
        self.current_mode = None
        self.base_dir.mkdir(exist_ok=True)
        logger.info(f"Storage manager initialized with base directory: {self.base_dir}")
    
    def create_mode_directory(self, mode: str) -> Path:
        """
        Create a directory for a specific scraping mode
        
        Args:
            mode: Scraping mode code
            
        Returns:
            Path to mode directory
        """
        mode_name = self.MODE_NAMES.get(mode, mode)
        mode_dir = self.base_dir / mode_name
        mode_dir.mkdir(exist_ok=True)
        
        # Save mode metadata
        metadata = {
            'mode_code': mode,
            'mode_name': mode_name,
            'created_at': datetime.now().isoformat()
        }
        
        metadata_file = mode_dir / "mode_metadata.json"
        if not metadata_file.exists():
            with open(metadata_file, 'w', encoding='utf-8') as f:
                json.dump(metadata, f, indent=2, ensure_ascii=False)
        
        self.current_mode_dir = mode_dir
        self.current_mode = mode
        logger.info(f"Created/accessed mode directory: {mode_dir}")
        return mode_dir
    
    def create_session(self, session_id: int, mode: str) -> Path:
        """
        Create a new session directory within the mode directory
        
        Args:
            session_id: Database session ID
            mode: Scraping mode used
            
        Returns:
            Path to session directory
        """
        # First ensure mode directory exists
        mode_dir = self.create_mode_directory(mode)
        
        # Create session directory
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        session_name = f"session_{session_id}_{timestamp}"
        self.current_session_dir = mode_dir / session_name
        self.current_session_dir.mkdir(exist_ok=True)
        
        # Create session metadata file
        metadata = {
            'session_id': session_id,
            'mode': mode,
            'mode_name': self.MODE_NAMES.get(mode, mode),
            'start_time': datetime.now().isoformat(),
            'base_dir': str(self.current_session_dir),
            'mode_dir': str(mode_dir)
        }
        
        metadata_file = self.current_session_dir / "session_metadata.json"
        with open(metadata_file, 'w', encoding='utf-8') as f:
            json.dump(metadata, f, indent=2, ensure_ascii=False)
        
        logger.info(f"Created session directory: {self.current_session_dir} in mode: {mode}")
        return self.current_session_dir
    
    def create_timestamp_directory(self, timestamp_info: Dict) -> Path:
        """
        Create a directory for a specific timestamp within the session directory
        
        Args:
            timestamp_info: Dictionary with timestamp information
            
        Returns:
            Path to timestamp directory
        """
        if not self.current_session_dir:
            raise ValueError("No active session. Call create_session first.")
        
        start_time = timestamp_info.get("start_time", "unknown")
        round_id = timestamp_info.get("round_id", "unknown")
        
        # Create safe directory name from timestamp
        safe_time = start_time.replace(":", "-").replace(" ", "_")
        timestamp_dir_name = f"timestamp_{safe_time}_round_{round_id}"
        timestamp_dir = self.current_session_dir / timestamp_dir_name
        timestamp_dir.mkdir(exist_ok=True)
        
        # Save timestamp metadata
        metadata_file = timestamp_dir / "timestamp_metadata.json"
        with open(metadata_file, 'w', encoding='utf-8') as f:
            json.dump(timestamp_info, f, indent=2, ensure_ascii=False)
        
        return timestamp_dir
    
    def create_match_directory(self, timestamp_dir: Path, match_data: MatchData) -> Path:
        """
        Create a directory for a specific match within a timestamp directory
        
        Args:
            timestamp_dir: Path to timestamp directory
            match_data: MatchData object
            
        Returns:
            Path to match directory
        """
        # Create safe directory name from match info
        home_team_safe = self._sanitize_filename(match_data.home_team)
        away_team_safe = self._sanitize_filename(match_data.away_team)
        match_time_safe = match_data.start_time.replace(":", "-").replace(" ", "_")
        
        match_dir_name = f"match_{home_team_safe}_vs_{away_team_safe}_{match_time_safe}_{match_data.match_id}"
        match_dir = timestamp_dir / match_dir_name
        match_dir.mkdir(exist_ok=True)
        
        # Save match metadata
        match_metadata = {
            'match_id': match_data.match_id,
            'round_id': match_data.round_id,
            'home_team': match_data.home_team,
            'away_team': match_data.away_team,
            'start_time': match_data.start_time,
            'end_time': match_data.end_time,
            'competition_id': match_data.competition_id,
            'timestamp_captured': match_data.timestamp_captured,
            'data_hash': match_data.data_hash
        }
        
        metadata_file = match_dir / "match_metadata.json"
        with open(metadata_file, 'w', encoding='utf-8') as f:
            json.dump(match_metadata, f, indent=2, ensure_ascii=False)
        
        return match_dir
    
    def save_market_data(self, match_dir: Path, market_name: str, market_data: Any):
        """
        Save market data to a JSON file in the match directory
        
        Args:
            match_dir: Path to match directory
            market_name: Name of the market
            market_data: Market data to save
        """
        # Create markets subdirectory
        markets_dir = match_dir / "markets"
        markets_dir.mkdir(exist_ok=True)
        
        # Save market data with timestamp
        timestamp = datetime.now().strftime("%H%M%S")
        market_file = markets_dir / f"market_{market_name}_{timestamp}.json"
        
        with open(market_file, 'w', encoding='utf-8') as f:
            json.dump(market_data, f, indent=2, ensure_ascii=False)
        
        # Also save a latest version (overwrite)
        latest_file = markets_dir / f"market_{market_name}_latest.json"
        with open(latest_file, 'w', encoding='utf-8') as f:
            json.dump(market_data, f, indent=2, ensure_ascii=False)
    
    def save_timestamp_summary(self, timestamp_dir: Path, summary_data: Dict):
        """
        Save summary data for a timestamp
        
        Args:
            timestamp_dir: Path to timestamp directory
            summary_data: Summary data to save
        """
        summary_file = timestamp_dir / "timestamp_summary.json"
        with open(summary_file, 'w', encoding='utf-8') as f:
            json.dump(summary_data, f, indent=2, ensure_ascii=False)
    
    def save_session_summary(self, summary_data: Dict):
        """
        Save session summary in the session directory
        
        Args:
            summary_data: Session summary data
        """
        if not self.current_session_dir:
            return
        
        summary_file = self.current_session_dir / "session_summary.json"
        with open(summary_file, 'w', encoding='utf-8') as f:
            json.dump(summary_data, f, indent=2, ensure_ascii=False)
        
        # Also save a copy with timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        timestamped_file = self.current_session_dir / f"session_summary_{timestamp}.json"
        shutil.copy(str(summary_file), str(timestamped_file))
    
    def get_mode_statistics(self, mode: Optional[str] = None) -> Dict[str, Any]:
        """
        Get statistics for a specific mode or all modes
        
        Args:
            mode: Specific mode to get stats for (None for all modes)
            
        Returns:
            Dictionary with mode statistics
        """
        stats = {
            'base_dir': str(self.base_dir),
            'modes': {},
            'total_sessions': 0,
            'total_size_mb': 0,
            'total_files': 0
        }
        
        if mode:
            modes_to_check = [mode]
        else:
            modes_to_check = list(self.MODE_NAMES.keys())
        
        for mode_code in modes_to_check:
            mode_name = self.MODE_NAMES.get(mode_code, mode_code)
            mode_dir = self.base_dir / mode_name
            
            if not mode_dir.exists():
                continue
            
            mode_stats = {
                'mode_code': mode_code,
                'mode_name': mode_name,
                'path': str(mode_dir),
                'sessions': [],
                'total_sessions': 0,
                'total_size_mb': 0,
                'total_files': 0
            }
            
            mode_size = 0
            mode_files = 0
            session_count = 0
            
            for session_dir in mode_dir.iterdir():
                if not session_dir.is_dir() or not session_dir.name.startswith('session_'):
                    continue
                
                session_info = {
                    'name': session_dir.name,
                    'path': str(session_dir),
                    'timestamps': 0,
                    'matches': 0,
                    'markets': 0,
                    'size_mb': 0,
                    'files': 0
                }
                
                session_size = 0
                session_files = 0
                timestamp_count = 0
                match_count = 0
                market_count = 0
                
                for timestamp_dir in session_dir.iterdir():
                    if not timestamp_dir.is_dir() or not timestamp_dir.name.startswith('timestamp_'):
                        continue
                    
                    timestamp_count += 1
                    
                    for match_dir in timestamp_dir.iterdir():
                        if not match_dir.is_dir() or not match_dir.name.startswith('match_'):
                            continue
                        
                        match_count += 1
                        
                        markets_dir = match_dir / "markets"
                        if markets_dir.exists():
                            for market_file in markets_dir.glob("*.json"):
                                if market_file.is_file() and not market_file.name.endswith('_latest.json'):
                                    market_count += 1
                                    file_size = market_file.stat().st_size
                                    session_size += file_size
                                    session_files += 1
                        
                        # Add match metadata
                        metadata_file = match_dir / "match_metadata.json"
                        if metadata_file.exists():
                            session_size += metadata_file.stat().st_size
                            session_files += 1
                    
                    # Add timestamp metadata and summary
                    for meta_file in timestamp_dir.glob("*.json"):
                        session_size += meta_file.stat().st_size
                        session_files += 1
                
                # Add session metadata and summary
                for meta_file in session_dir.glob("*.json"):
                    session_size += meta_file.stat().st_size
                    session_files += 1
                
                session_info['timestamps'] = timestamp_count
                session_info['matches'] = match_count
                session_info['markets'] = market_count
                session_info['size_mb'] = round(session_size / (1024 * 1024), 3)
                session_info['files'] = session_files
                
                mode_stats['sessions'].append(session_info)
                session_count += 1
                mode_size += session_size
                mode_files += session_files
            
            mode_stats['total_sessions'] = session_count
            mode_stats['total_size_mb'] = round(mode_size / (1024 * 1024), 3)
            mode_stats['total_files'] = mode_files
            
            stats['modes'][mode_name] = mode_stats
            stats['total_sessions'] += session_count
            stats['total_size_mb'] += mode_stats['total_size_mb']
            stats['total_files'] += mode_files
        
        stats['total_size_mb'] = round(stats['total_size_mb'], 3)
        return stats
    
    def get_session_structure_report(self) -> Dict[str, Any]:
        """
        Generate a report of the current session's directory structure
        
        Returns:
            Dictionary with structure information
        """
        if not self.current_session_dir or not self.current_session_dir.exists():
            return {}
        
        report = {
            'mode': self.current_mode,
            'mode_name': self.MODE_NAMES.get(self.current_mode, self.current_mode),
            'session_dir': str(self.current_session_dir),
            'timestamps': [],
            'total_size_mb': 0,
            'total_files': 0
        }
        
        total_size = 0
        total_files = 0
        
        for timestamp_dir in self.current_session_dir.iterdir():
            if not timestamp_dir.is_dir() or not timestamp_dir.name.startswith('timestamp_'):
                continue
            
            timestamp_info = {
                'name': timestamp_dir.name,
                'path': str(timestamp_dir),
                'matches': [],
                'size_mb': 0,
                'files': 0
            }
            
            timestamp_size = 0
            timestamp_files = 0
            
            for match_dir in timestamp_dir.iterdir():
                if not match_dir.is_dir() or not match_dir.name.startswith('match_'):
                    continue
                
                match_info = {
                    'name': match_dir.name,
                    'path': str(match_dir),
                    'markets': [],
                    'size_mb': 0,
                    'files': 0
                }
                
                match_size = 0
                match_files = 0
                
                markets_dir = match_dir / "markets"
                if markets_dir.exists():
                    for market_file in markets_dir.glob("*.json"):
                        if market_file.is_file():
                            market_name = market_file.stem
                            file_size = market_file.stat().st_size / (1024 * 1024)
                            
                            match_info['markets'].append({
                                'name': market_name,
                                'file': market_file.name,
                                'size_mb': round(file_size, 3)
                            })
                            
                            match_size += file_size
                            match_files += 1
                
                # Add match metadata file
                metadata_file = match_dir / "match_metadata.json"
                if metadata_file.exists():
                    metadata_size = metadata_file.stat().st_size / (1024 * 1024)
                    match_size += metadata_size
                    match_files += 1
                
                match_info['size_mb'] = round(match_size, 3)
                match_info['files'] = match_files
                timestamp_info['matches'].append(match_info)
                
                timestamp_size += match_size
                timestamp_files += match_files
            
            # Add timestamp metadata file
            metadata_file = timestamp_dir / "timestamp_metadata.json"
            if metadata_file.exists():
                metadata_size = metadata_file.stat().st_size / (1024 * 1024)
                timestamp_size += metadata_size
                timestamp_files += 1
            
            # Add timestamp summary file
            summary_file = timestamp_dir / "timestamp_summary.json"
            if summary_file.exists():
                summary_size = summary_file.stat().st_size / (1024 * 1024)
                timestamp_size += summary_size
                timestamp_files += 1
            
            timestamp_info['size_mb'] = round(timestamp_size, 3)
            timestamp_info['files'] = timestamp_files
            report['timestamps'].append(timestamp_info)
            
            total_size += timestamp_size
            total_files += timestamp_files
        
        # Add session metadata file
        session_metadata = self.current_session_dir / "session_metadata.json"
        if session_metadata.exists():
            total_size += session_metadata.stat().st_size / (1024 * 1024)
            total_files += 1
        
        # Add session summary file
        session_summary = self.current_session_dir / "session_summary.json"
        if session_summary.exists():
            total_size += session_summary.stat().st_size / (1024 * 1024)
            total_files += 1
        
        report['total_size_mb'] = round(total_size, 3)
        report['total_files'] = total_files
        
        return report
    
    def _sanitize_filename(self, filename: str) -> str:
        """
        Sanitize a string to be safe for filenames
        
        Args:
            filename: Original string
            
        Returns:
            Sanitized string safe for filenames
        """
        # Replace invalid characters with underscores
        invalid_chars = '<>:"/\\|?*'
        for char in invalid_chars:
            filename = filename.replace(char, '_')
        
        # Limit length and strip
        return filename[:50].strip()


class DatabaseManager:
    """Manages database operations with batch writing capability"""
    
    def __init__(self, db_path: str = "odds_data.db"):
        """
        Initialize database manager
        
        Args:
            db_path: Path to SQLite database file
        """
        self.db_path = db_path
        self.batch_size = 100  # Number of records to batch before writing
        self.match_batch = []  # Batch for matches
        self.odds_batch = []   # Batch for odds
        self.init_database()
    
    @contextmanager
    def get_connection(self):
        """Context manager for database connections"""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()
    
    def init_database(self):
        """Initialize database schema with optimized indexes"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            # Enable foreign keys and WAL mode for better performance
            cursor.execute("PRAGMA foreign_keys = ON")
            cursor.execute("PRAGMA journal_mode = WAL")
            
            # Matches table - stores unique match information
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS matches (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    match_id VARCHAR(50) NOT NULL,
                    round_id VARCHAR(50) NOT NULL,
                    home_team VARCHAR(100) NOT NULL,
                    away_team VARCHAR(100) NOT NULL,
                    start_time TIMESTAMP NOT NULL,
                    end_time TIMESTAMP,
                    competition_id VARCHAR(50),
                    first_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(match_id, start_time)
                )
            """)
            
            # Odds table - stores odds data for each match at capture time
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS odds (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    match_id VARCHAR(50) NOT NULL,
                    market_name VARCHAR(50) NOT NULL,
                    odds_data JSON NOT NULL,
                    timestamp_captured TIMESTAMP NOT NULL,
                    data_hash VARCHAR(32) UNIQUE NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (match_id) REFERENCES matches(match_id)
                )
            """)
            
            # Match markets table - tracks which markets are available for each match
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS match_markets (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    match_id VARCHAR(50) NOT NULL,
                    market_name VARCHAR(50) NOT NULL,
                    first_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(match_id, market_name),
                    FOREIGN KEY (match_id) REFERENCES matches(match_id)
                )
            """)
            
            # Scraping sessions table - tracks each scraping run
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS scraping_sessions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    start_time TIMESTAMP NOT NULL,
                    end_time TIMESTAMP,
                    mode VARCHAR(50),
                    timestamps_processed INTEGER,
                    matches_processed INTEGER,
                    odds_inserted INTEGER,
                    status VARCHAR(20)
                )
            """)
            
            # Create indexes for performance
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_matches_start_time ON matches(start_time)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_matches_teams ON matches(home_team, away_team)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_odds_match_id ON odds(match_id)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_odds_timestamp ON odds(timestamp_captured)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_odds_hash ON odds(data_hash)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_match_markets_match ON match_markets(match_id)")
            
            conn.commit()
            logger.info("Database initialized successfully")
    
    def add_match_to_batch(self, match_data: MatchData):
        """
        Add match data to batch for later insertion
        
        Args:
            match_data: MatchData object to add to batch
        """
        self.match_batch.append(match_data)
        
        # Also add odds to odds batch
        for market_name, market_data in match_data.odds.items():
            self.odds_batch.append({
                'match_id': match_data.match_id,
                'market_name': market_name,
                'odds_data': json.dumps(market_data, ensure_ascii=False),
                'timestamp_captured': match_data.timestamp_captured,
                'data_hash': hashlib.md5(
                    f"{match_data.match_id}_{market_name}_{match_data.timestamp_captured}".encode()
                ).hexdigest()
            })
        
        # Write if batch size reached
        if len(self.match_batch) >= self.batch_size:
            self.flush_batches()
    
    def flush_batches(self):
        """Write all batched data to database"""
        if not self.match_batch and not self.odds_batch:
            return
        
        logger.info(f"Flushing batches: {len(self.match_batch)} matches, {len(self.odds_batch)} odds records")
        
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            try:
                # Start transaction
                cursor.execute("BEGIN TRANSACTION")
                
                # Insert/update matches
                for match in self.match_batch:
                    cursor.execute("""
                        INSERT INTO matches (match_id, round_id, home_team, away_team, start_time, end_time, competition_id, last_updated)
                        VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                        ON CONFLICT(match_id, start_time) DO UPDATE SET
                            round_id = excluded.round_id,
                            home_team = excluded.home_team,
                            away_team = excluded.away_team,
                            end_time = excluded.end_time,
                            competition_id = excluded.competition_id,
                            last_updated = CURRENT_TIMESTAMP
                    """, (
                        match.match_id, match.round_id, match.home_team, match.away_team,
                        match.start_time, match.end_time, match.competition_id
                    ))
                
                # Insert odds (skip duplicates based on hash)
                for odds in self.odds_batch:
                    try:
                        cursor.execute("""
                            INSERT INTO odds (match_id, market_name, odds_data, timestamp_captured, data_hash)
                            VALUES (?, ?, ?, ?, ?)
                        """, (
                            odds['match_id'], odds['market_name'], odds['odds_data'],
                            odds['timestamp_captured'], odds['data_hash']
                        ))
                    except sqlite3.IntegrityError:
                        # Duplicate hash - skip
                        logger.debug(f"Skipping duplicate odds record: {odds['data_hash']}")
                        continue
                    
                    # Update match_markets
                    cursor.execute("""
                        INSERT INTO match_markets (match_id, market_name, last_updated)
                        VALUES (?, ?, CURRENT_TIMESTAMP)
                        ON CONFLICT(match_id, market_name) DO UPDATE SET
                            last_updated = CURRENT_TIMESTAMP
                    """, (odds['match_id'], odds['market_name']))
                
                conn.commit()
                logger.info(f"Successfully wrote {len(self.match_batch)} matches and {len(self.odds_batch)} odds records")
                
            except Exception as e:
                conn.rollback()
                logger.error(f"Error writing to database: {e}")
                raise
            finally:
                # Clear batches
                self.match_batch.clear()
                self.odds_batch.clear()
    
    def create_scraping_session(self, mode: str) -> int:
        """
        Create a new scraping session record
        
        Args:
            mode: Scraping mode being used
            
        Returns:
            Session ID
        """
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO scraping_sessions (start_time, mode, status)
                VALUES (CURRENT_TIMESTAMP, ?, 'running')
            """, (mode,))
            conn.commit()
            return cursor.lastrowid
    
    def update_scraping_session(self, session_id: int, timestamps_processed: int, 
                               matches_processed: int, odds_inserted: int, status: str = 'completed'):
        """
        Update scraping session with final statistics
        
        Args:
            session_id: Session ID to update
            timestamps_processed: Number of timestamps processed
            matches_processed: Number of matches processed
            odds_inserted: Number of odds records inserted
            status: Final status (completed/failed)
        """
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                UPDATE scraping_sessions
                SET end_time = CURRENT_TIMESTAMP,
                    timestamps_processed = ?,
                    matches_processed = ?,
                    odds_inserted = ?,
                    status = ?
                WHERE id = ?
            """, (timestamps_processed, matches_processed, odds_inserted, status, session_id))
            conn.commit()
    
    def get_database_stats(self) -> Dict[str, Any]:
        """Get database statistics"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            stats = {}
            
            # Total matches
            cursor.execute("SELECT COUNT(*) FROM matches")
            stats['total_matches'] = cursor.fetchone()[0]
            
            # Total odds records
            cursor.execute("SELECT COUNT(*) FROM odds")
            stats['total_odds'] = cursor.fetchone()[0]
            
            # Unique markets
            cursor.execute("SELECT COUNT(DISTINCT market_name) FROM odds")
            stats['unique_markets'] = cursor.fetchone()[0]
            
            # Date range
            cursor.execute("""
                SELECT MIN(start_time), MAX(start_time) 
                FROM matches
            """)
            min_date, max_date = cursor.fetchone()
            stats['date_range'] = f"{min_date} to {max_date}" if min_date and max_date else "No data"
            
            # Database size
            db_size = os.path.getsize(self.db_path) if os.path.exists(self.db_path) else 0
            stats['database_size_mb'] = round(db_size / (1024 * 1024), 2)
            
            return stats
    
    def close(self):
        """Close database connection and flush any remaining batches"""
        if self.match_batch or self.odds_batch:
            logger.info(f"Flushing remaining batches on close...")
            self.flush_batches()


class VirtualOddsScraper:
    def __init__(self, cache_ttl: int = 3600, max_workers: int = 1, 
                 db_path: str = "odds_data.db", use_storage_manager: bool = True):
        """
        Initialize the scraper with cache and configuration
        
        Args:
            cache_ttl: Time-to-live for cache in seconds (default 1 hour)
            max_workers: Maximum number of concurrent threads for API calls
            db_path: Path to SQLite database file
            use_storage_manager: Whether to use the nested directory storage manager
        """
        # Cache for storing match data (TTL cache auto-expires entries)
        self.cache = TTLCache(maxsize=1000, ttl=cache_ttl)
        
        # Initialize database manager
        self.db = DatabaseManager(db_path)
        self.session_id = None
        self.current_mode = None
        
        # Initialize storage manager if requested
        self.use_storage_manager = use_storage_manager
        if use_storage_manager:
            self.storage = StorageManager(base_dir="scraped_data")
        
        # List of all available markets from the API responses
        self.available_markets = [
            "1X2", "GG", "DC", "TG15", "TG25", "TG35", "1X2OU15", "1X2OU25",
            "1X2OU35", "1X2OU45", "1X2OU55", "CS", "HS", "DCH", "H1X2", "1X2G",
            "DR", "FTS", "HGG", "HX1", "HX2", "MG", "T1G", "T1OU15", "T2G",
            "T2OU15", "TFG", "TG", "TGOE"
        ]
        
        # Base API URL
        self.base_url = "https://odibets.com/pxy/virtuals"
        
        # Common headers from your API calls
        self.headers = {
            "accept": "application/json, text/plain, */*",
            "accept-encoding": "gzip, deflate, br, zstd",
            "accept-language": "en-US,en;q=0.9",
            "authorization": "Bearer",
            "content-type": "application/json",
            "referer": "https://odibets.com/odileague",
            "sec-ch-ua": '"Not:A-Brand";v="99", "Google Chrome";v="145", "Chromium";v="145"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
            "sec-fetch-dest": "empty",
            "sec-fetch-mode": "cors",
            "sec-fetch-site": "same-origin",
            "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36",
            "x-odi-key": "aWRM2EDN0IzN3EjK1QTMqUWbvJHaDpyc39GZul2VqYTZ1NWZxlDdtNWOz1GZsF2NpJzbwQXN0zc="
        }
        
        self.max_workers = max_workers
        self.running = True
        self.session = self._create_session()
        
        # Statistics tracking
        self.stats = {
            "total_timestamps_processed": 0,
            "total_matches_processed": 0,
            "total_markets_fetched": 0,
            "total_odds_inserted": 0,
            "failed_requests": 0,
            "start_time": None,
            "end_time": None,
            "api_calls_made": 0,
            "timestamps_skipped_low_time": 0,
            "timestamps_skipped_future": 0,
            "timestamps_skipped_negative": 0,
            "target_time_before_match": 0,
            "timestamps_skipped_missed_target": 0,
            "timestamps_monitored": 0,
            "continuous_scan_cycles": 0,
            "new_timestamps_discovered": 0
        }
        
        # Track current timestamp directory for storage
        self.current_timestamp_dir = None
    
    def _create_session(self) -> requests.Session:
        """Create a requests session with retry strategy and connection pooling"""
        session = requests.Session()
        
        # Configure retry strategy
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        
        adapter = HTTPAdapter(
            max_retries=retry_strategy,
            pool_connections=10,
            pool_maxsize=20
        )
        
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        
        return session
    
    def _make_request(self, params: Dict, timeout: int = 15) -> Optional[Dict]:
        """
        Make an HTTP request with improved timeout and error handling
        """
        self.stats["api_calls_made"] += 1
        
        for attempt in range(3):
            try:
                response = self.session.get(
                    self.base_url,
                    headers=self.headers,
                    params=params,
                    timeout=timeout
                )
                response.raise_for_status()
                return response.json()
                
            except requests.exceptions.Timeout:
                logger.warning(f"Timeout on attempt {attempt + 1}/3 for period: {params.get('period', 'N/A')}, market: {params.get('sub_type_id', 'N/A')}")
                if attempt < 2:
                    time.sleep(2 ** attempt)
                self.stats["failed_requests"] += 1
                    
            except requests.exceptions.RequestException as e:
                logger.warning(f"Request error on attempt {attempt + 1}/3: {e}")
                if attempt < 2:
                    time.sleep(2 ** attempt)
                self.stats["failed_requests"] += 1
                    
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
                self.stats["failed_requests"] += 1
                break
        
        return None
    
    def discover_available_timestamps(self, start_period: str, max_attempts: int = 5) -> List[Dict]:
        """
        Discover available timestamps by trying different start times
        
        Args:
            start_period: Starting timestamp to try
            max_attempts: Maximum number of attempts to find timestamps
            
        Returns:
            List of period dictionaries
        """
        logger.info(f"Attempting to discover available timestamps starting from {start_period}")
        
        # Try the original start time
        periods = self.get_timestamps_from_schedule(start_period)
        if periods:
            logger.info(f"Found {len(periods)} timestamps at {start_period}")
            return periods
        
        # If no timestamps found, try going forward in 2-minute increments
        for attempt in range(1, max_attempts + 1):
            future_time = (datetime.strptime(start_period, "%Y-%m-%d %H:%M:%S") + 
                          timedelta(minutes=attempt * 2)).strftime("%Y-%m-%d %H:%M:%S")
            
            logger.info(f"Attempt {attempt}: Trying future time {future_time}")
            periods = self.get_timestamps_from_schedule(future_time)
            if periods:
                logger.info(f"Found {len(periods)} timestamps at {future_time}")
                return periods
            
            time.sleep(1)
        
        # If still no timestamps, try every 2 minutes for the next hour
        logger.info("Trying to find any future timestamps...")
        base_time = datetime.strptime(start_period, "%Y-%m-%d %H:%M:%S")
        for minutes_ahead in range(2, 60, 2):
            test_time = (base_time + timedelta(minutes=minutes_ahead)).strftime("%Y-%m-%d %H:%M:%S")
            periods = self.get_timestamps_from_schedule(test_time)
            if periods:
                logger.info(f"Success! Found {len(periods)} timestamps at {test_time}")
                return periods
            time.sleep(0.5)
        
        logger.error("Could not find any available timestamps after multiple attempts")
        return []
    
    def get_timestamps_from_schedule(self, start_period: str) -> List[Dict]:
        """
        Fetch the schedule and extract all timestamps
        """
        params = {
            "competition_id": "1",
            "tab": "",
            "period": start_period,
            "level": "3",
            "platform": "desktop",
            "view": "odileague",
            "resource": "virtuals"
        }
        
        data = self._make_request(params, timeout=15)
        
        if data and data.get("status_code") == 200:
            periods = data.get("data", {}).get("periods", [])
            if periods:
                logger.info(f"Retrieved {len(periods)} periods/timestamps from schedule at {start_period}")
                if len(periods) > 0:
                    first_few = [p.get("start_time") for p in periods[:3]]
                    logger.debug(f"First few timestamps: {first_few}")
            return periods
        else:
            logger.debug(f"No periods retrieved for {start_period}")
            return []
    
    def calculate_seconds_until_match(self, match_start_time: str) -> float:
        """
        Calculate seconds remaining until a match starts
        """
        try:
            match_time = datetime.strptime(match_start_time, "%Y-%m-%d %H:%M:%S")
            now = datetime.now()
            
            time_difference = (match_time - now).total_seconds()
            return time_difference
        except Exception as e:
            logger.error(f"Error calculating time for {match_start_time}: {e}")
            return float('inf')
    
    def is_timestamp_negative(self, start_time: str) -> bool:
        """
        Check if a timestamp is negative (match has already started)
        
        Args:
            start_time: The timestamp to check
            
        Returns:
            True if the match has already started (negative time), False otherwise
        """
        seconds_until = self.calculate_seconds_until_match(start_time)
        is_negative = seconds_until < 0
        
        if is_negative:
            logger.info(f"⏭️ Timestamp {start_time} has negative time ({seconds_until:.0f} seconds) - match has already started, skipping")
            self.stats["timestamps_skipped_negative"] += 1
        
        return is_negative
    
    def fetch_market_odds(self, period: str, market: str) -> Optional[Dict]:
        """
        Fetch odds for a specific market at a given period
        
        Returns:
            Dictionary with market name and list of all matches with their data
        """
        params = {
            "competition_id": "1",
            "tab": "",
            "period": period,
            "sub_type_id": market,
            "level": "4",
            "platform": "desktop",
            "view": "odileague",
            "resource": "virtuals"
        }
        
        data = self._make_request(params, timeout=10)
        
        if data and data.get("status_code") == 200:
            matches = data.get("data", {}).get("matches", [])
            if matches:
                self.stats["total_markets_fetched"] += 1
                return {
                    "market": market,
                    "matches": matches  # Return ALL matches for this market at this timestamp
                }
        
        return None
    
    def process_single_timestamp(self, period_info: Dict, processed_markets: Set[str]) -> List[MatchData]:
        """
        Process a single timestamp by fetching odds for all markets
        This now handles multiple matches per timestamp and saves to nested directories
        
        Returns:
            List of MatchData objects (one per match per market)
        """
        start_time = period_info.get("start_time")
        round_id = period_info.get("round_id")
        
        if not start_time or not round_id:
            logger.warning(f"Invalid period info: {period_info}")
            return []
        
        # Check for negative timestamps (matches that have already started)
        if self.is_timestamp_negative(start_time):
            logger.info(f"Skipping negative timestamp: {start_time}")
            return []
        
        # Check cache for this timestamp (all matches combined)
        cache_key = f"{round_id}_{start_time}"
        if cache_key in self.cache:
            logger.info(f"Timestamp {start_time} already in cache, skipping")
            return self.cache[cache_key]
        
        logger.info(f"Processing timestamp {start_time} (Round: {round_id})")
        
        # Create timestamp directory if using storage manager
        if self.use_storage_manager and hasattr(self, 'storage'):
            self.current_timestamp_dir = self.storage.create_timestamp_directory(period_info)
        
        # Dictionary to store all matches with their odds
        matches_dict = {}
        successful_markets = 0
        
        for market in self.available_markets:
            if not self.running:
                break
            
            market_key = f"{cache_key}_{market}"
            
            if market_key in processed_markets:
                continue
            
            logger.debug(f"Fetching {market} odds for {start_time}")
            result = self.fetch_market_odds(start_time, market)
            
            if result and result.get("matches"):
                market_name = result["market"]
                matches = result["matches"]
                
                # Process each match from this market response
                for match_data in matches:
                    match_id = match_data.get("parent_match_id")
                    
                    if not match_id:
                        continue
                    
                    # If this match isn't in our dictionary yet, create an entry
                    if match_id not in matches_dict:
                        matches_dict[match_id] = {
                            "match_id": match_id,
                            "round_id": match_data.get("round_id", round_id),
                            "home_team": match_data.get("home_team", ""),
                            "away_team": match_data.get("away_team", ""),
                            "start_time": match_data.get("start_time", start_time),
                            "end_time": match_data.get("end_time", ""),
                            "competition_id": match_data.get("competition_id", "1"),
                            "odds": {},  # Will store all markets for this match
                            "timestamp_captured": datetime.now().isoformat()
                        }
                    
                    # Add this market's odds to the match
                    matches_dict[match_id]["odds"][market_name] = match_data
                
                processed_markets.add(market_key)
                successful_markets += 1
                logger.info(f"[SUCCESS] Fetched {market} odds for {start_time} - found {len(matches)} matches")
            else:
                logger.debug(f"[FAILED] Could not fetch {market} odds for {start_time}")
            
            time.sleep(0.3)
        
        # Convert dictionary to list of MatchData objects and save to storage
        match_results = []
        for match_id, match_info in matches_dict.items():
            match_obj = MatchData(
                match_id=match_info["match_id"],
                round_id=match_info["round_id"],
                home_team=match_info["home_team"],
                away_team=match_info["away_team"],
                start_time=match_info["start_time"],
                end_time=match_info["end_time"],
                competition_id=match_info["competition_id"],
                odds=match_info["odds"],
                timestamp_captured=match_info["timestamp_captured"]
            )
            match_results.append(match_obj)
            
            # Add to database batch
            self.db.add_match_to_batch(match_obj)
            self.stats["total_odds_inserted"] += len(match_obj.odds)
            
            # Save to nested directory structure if storage manager is enabled
            if self.use_storage_manager and hasattr(self, 'storage') and self.current_timestamp_dir:
                # Create match directory
                match_dir = self.storage.create_match_directory(self.current_timestamp_dir, match_obj)
                
                # Save each market's data
                for market_name, market_data in match_obj.odds.items():
                    self.storage.save_market_data(match_dir, market_name, market_data)
        
        if match_results:
            self.cache[cache_key] = match_results
            self.stats["total_timestamps_processed"] += 1
            self.stats["total_matches_processed"] += len(match_results)
            logger.info(f"Cached {len(match_results)} matches with {successful_markets}/{len(self.available_markets)} markets for {start_time}")
            
            # Save timestamp summary
            if self.use_storage_manager and hasattr(self, 'storage') and self.current_timestamp_dir:
                timestamp_summary = {
                    'timestamp': start_time,
                    'round_id': round_id,
                    'matches_processed': len(match_results),
                    'markets_fetched': successful_markets,
                    'total_markets': len(self.available_markets),
                    'match_ids': [m.match_id for m in match_results]
                }
                self.storage.save_timestamp_summary(self.current_timestamp_dir, timestamp_summary)
            
            # Log the teams found
            teams_found = [f"{m.home_team} vs {m.away_team}" for m in match_results]
            logger.info(f"Matches at {start_time}: {', '.join(teams_found)}")
        else:
            logger.warning(f"No results fetched for timestamp {start_time}")
        
        return match_results
    
    def run_single_mode_all_timestamps(self, start_period: Optional[str] = None):
        """
        Run scraper in single mode - process ALL discovered timestamps once
        No user input required for number of timestamps
        
        Args:
            start_period: Starting timestamp to begin discovery
        """
        logger.info("=" * 50)
        logger.info("RUNNING IN SINGLE MODE - Processing ALL discovered timestamps")
        logger.info("=" * 50)
        
        # Create scraping session
        self.session_id = self.db.create_scraping_session("single_all")
        self.current_mode = "single_all"
        
        # Create storage session if enabled
        if self.use_storage_manager and hasattr(self, 'storage'):
            self.storage.create_session(self.session_id, "single_all")
        
        if not start_period:
            # Round to nearest even minute
            now = datetime.now()
            minute = now.minute
            if minute % 2 != 0:
                minute += 1
            start_period = now.replace(minute=minute, second=0).strftime("%Y-%m-%d %H:%M:%S")
        
        logger.info(f"Initial period: {start_period}")
        
        # Discover available timestamps
        periods = self.discover_available_timestamps(start_period)
        
        if not periods:
            logger.error("No periods retrieved after discovery, exiting...")
            return
        
        logger.info(f"Found {len(periods)} timestamps in schedule")
        
        # Filter out negative timestamps before displaying
        valid_periods = []
        negative_timestamps = []
        
        for period in periods:
            start_time = period.get("start_time")
            if self.is_timestamp_negative(start_time):
                negative_timestamps.append(period)
            else:
                valid_periods.append(period)
        
        if negative_timestamps:
            logger.info(f"Filtered out {len(negative_timestamps)} negative timestamps (matches already started)")
        
        logger.info(f"Will process {len(valid_periods)} valid timestamps:")
        for i, period in enumerate(valid_periods, 1):
            start_time = period.get("start_time")
            seconds_until = self.calculate_seconds_until_match(start_time)
            logger.info(f"  {i}. {start_time} ({seconds_until:.0f} seconds from now)")
        
        if not valid_periods:
            logger.warning("No valid timestamps to process (all are negative)")
            self._print_summary()
            return
        
        # Ask for confirmation before proceeding
        print(f"\nReady to process {len(valid_periods)} timestamps.")
        proceed = input("Proceed with scraping? (y/n, default y): ").strip().lower()
        if proceed == 'n':
            logger.info("Scraping cancelled by user")
            return
        
        processed_timestamps = set()
        processed_markets = set()
        
        # Process ONLY the valid timestamps
        for i, period_info in enumerate(valid_periods, 1):
            if not self.running:
                break
            
            start_time = period_info.get("start_time")
            
            if start_time in processed_timestamps:
                continue
            
            logger.info(f"Processing timestamp {i}/{len(valid_periods)}: {start_time}")
            
            results = self.process_single_timestamp(period_info, processed_markets)
            
            if results:
                processed_timestamps.add(start_time)
            
            # Small delay between timestamps to avoid rate limiting
            if i < len(valid_periods):
                time.sleep(2)
        
        logger.info(f"Completed processing {len(processed_timestamps)} out of {len(valid_periods)} valid timestamps")
        self._print_summary()
    
    def run_testing_single_mode(self, start_period: Optional[str] = None, num_timestamps: int = 10):
        """
        Run scraper in testing single mode - process the first N timestamps regardless of time
        
        Args:
            start_period: Starting timestamp to begin discovery
            num_timestamps: Number of timestamps to process (default 10)
        """
        logger.info("=" * 50)
        logger.info(f"RUNNING IN TESTING SINGLE MODE - Processing first {num_timestamps} timestamps")
        logger.info("=" * 50)
        
        # Create scraping session
        self.session_id = self.db.create_scraping_session("testing_single")
        self.current_mode = "testing_single"
        
        # Create storage session if enabled
        if self.use_storage_manager and hasattr(self, 'storage'):
            self.storage.create_session(self.session_id, "testing_single")
        
        if not start_period:
            # Round to nearest even minute
            now = datetime.now()
            minute = now.minute
            if minute % 2 != 0:
                minute += 1
            start_period = now.replace(minute=minute, second=0).strftime("%Y-%m-%d %H:%M:%S")
        
        logger.info(f"Initial period: {start_period}")
        
        # Discover available timestamps
        periods = self.discover_available_timestamps(start_period)
        
        if not periods:
            logger.error("No periods retrieved after discovery, exiting...")
            return
        
        logger.info(f"Found {len(periods)} timestamps in schedule")
        
        # Filter out negative timestamps
        valid_periods = []
        for period in periods:
            start_time = period.get("start_time")
            if not self.is_timestamp_negative(start_time):
                valid_periods.append(period)
        
        if len(valid_periods) < len(periods):
            logger.info(f"Filtered out {len(periods) - len(valid_periods)} negative timestamps")
        
        # Take the first N valid timestamps to process
        timestamps_to_process = valid_periods[:num_timestamps]
        
        if len(timestamps_to_process) < num_timestamps:
            logger.warning(f"Only found {len(timestamps_to_process)} valid timestamps out of requested {num_timestamps}")
        
        logger.info(f"Will process the first {len(timestamps_to_process)} valid timestamps:")
        for i, period in enumerate(timestamps_to_process, 1):
            start_time = period.get("start_time")
            seconds_until = self.calculate_seconds_until_match(start_time)
            logger.info(f"  {i}. {start_time} ({seconds_until:.0f} seconds from now)")
        
        if not timestamps_to_process:
            logger.warning("No valid timestamps to process")
            self._print_summary()
            return
        
        processed_timestamps = set()
        processed_markets = set()
        
        # Process the selected timestamps
        for i, period_info in enumerate(timestamps_to_process, 1):
            if not self.running:
                break
            
            start_time = period_info.get("start_time")
            
            if start_time in processed_timestamps:
                continue
            
            logger.info(f"Processing timestamp {i}/{len(timestamps_to_process)}: {start_time}")
            
            results = self.process_single_timestamp(period_info, processed_markets)
            
            if results:
                processed_timestamps.add(start_time)
            
            # Small delay between timestamps
            if i < len(timestamps_to_process):
                time.sleep(2)
        
        self._print_summary()
    
    def run_continuous_mode_production(self, start_period: Optional[str] = None):
        """
        PRODUCTION CONTINUOUS MODE: Initially scrapes ALL available timestamps,
        then periodically checks for and scrapes ONLY new timestamps every 2 minutes
        """
        logger.info("=" * 50)
        logger.info("RUNNING IN PRODUCTION CONTINUOUS MODE")
        logger.info("=" * 50)
        logger.info("Phase 1: Initial bulk scrape of ALL available timestamps")
        
        # Create scraping session
        self.session_id = self.db.create_scraping_session("continuous_prod")
        self.current_mode = "continuous_prod"
        
        # Create storage session if enabled
        if self.use_storage_manager and hasattr(self, 'storage'):
            self.storage.create_session(self.session_id, "continuous_prod")
        
        if not start_period:
            # Round to nearest even minute for virtual events
            now = datetime.now()
            minute = now.minute
            if minute % 2 != 0:
                minute += 1
            start_period = now.replace(minute=minute, second=0).strftime("%Y-%m-%d %H:%M:%S")
        
        logger.info(f"Initial period: {start_period}")
        
        # Phase 1: Initial bulk scrape of all available timestamps
        periods = self.discover_available_timestamps(start_period, max_attempts=5)
        
        if not periods:
            logger.error("No periods retrieved during initial scrape, exiting...")
            return
        
        logger.info(f"Found {len(periods)} timestamps for initial bulk scrape")
        
        # Filter out negative timestamps from initial batch
        valid_initial_periods = []
        negative_count = 0
        
        for period in periods:
            start_time = period.get("start_time")
            if not self.is_timestamp_negative(start_time):
                valid_initial_periods.append(period)
            else:
                negative_count += 1
        
        if negative_count > 0:
            logger.info(f"Filtered out {negative_count} negative timestamps from initial batch")
        
        logger.info(f"Processing {len(valid_initial_periods)} valid timestamps initially")
        
        # Store all initially discovered timestamps
        all_known_timestamps = set()
        processed_timestamps = set()
        processed_markets = set()
        
        # Process ONLY valid timestamps in the initial batch
        for i, period_info in enumerate(valid_initial_periods, 1):
            if not self.running:
                break
            
            start_time = period_info.get("start_time")
            all_known_timestamps.add(start_time)
            
            logger.info(f"Initial scrape [{i}/{len(valid_initial_periods)}]: Processing timestamp {start_time}")
            
            results = self.process_single_timestamp(period_info, processed_markets)
            
            if results:
                processed_timestamps.add(start_time)
            
            # Small delay between timestamps to avoid rate limiting
            if i < len(valid_initial_periods):
                time.sleep(2)
        
        logger.info(f"Initial bulk scrape complete. Processed {len(processed_timestamps)}/{len(valid_initial_periods)} valid timestamps")
        
        # Phase 2: Continuous monitoring for new timestamps
        logger.info("=" * 50)
        logger.info("Phase 2: Entering continuous monitoring mode")
        logger.info("Will check for new timestamps every 2 minutes")
        logger.info("=" * 50)
        
        consecutive_errors = 0
        max_consecutive_errors = 5
        loop_count = 0
        
        while self.running:
            loop_count += 1
            self.stats["continuous_scan_cycles"] += 1
            
            # Wait 2 minutes before next scan
            logger.info(f"\nWaiting 2 minutes before scan #{loop_count}...")
            for remaining in range(120, 0, -1):
                if not self.running:
                    break
                if remaining % 30 == 0:  # Log every 30 seconds
                    logger.info(f"Next scan in {remaining} seconds...")
                time.sleep(1)
            
            if not self.running:
                break
            
            logger.info(f"\n{'='*40}")
            logger.info(f"Scan #{loop_count}: Checking for new timestamps")
            logger.info(f"{'='*40}")
            
            # Discover current available timestamps
            current_periods = self.discover_available_timestamps(start_period, max_attempts=3)
            
            if not current_periods:
                consecutive_errors += 1
                logger.warning(f"No periods found (error {consecutive_errors}/{max_consecutive_errors})")
                
                if consecutive_errors >= max_consecutive_errors:
                    logger.error("Too many consecutive errors, stopping...")
                    break
                
                continue
            
            consecutive_errors = 0
            
            # Find new timestamps that weren't in our known set (and are not negative)
            current_timestamps = set()
            new_timestamps = []
            
            for period_info in current_periods:
                start_time = period_info.get("start_time")
                current_timestamps.add(start_time)
                
                # Check if this is a new timestamp and not negative
                if start_time not in all_known_timestamps and not self.is_timestamp_negative(start_time):
                    new_timestamps.append(period_info)
                    all_known_timestamps.add(start_time)
                    self.stats["new_timestamps_discovered"] += 1
            
            # Process any new valid timestamps found
            if new_timestamps:
                logger.info(f"Found {len(new_timestamps)} new valid timestamp(s)!")
                
                for i, period_info in enumerate(new_timestamps, 1):
                    if not self.running:
                        break
                    
                    start_time = period_info.get("start_time")
                    seconds_until = self.calculate_seconds_until_match(start_time)
                    
                    logger.info(f"New timestamp [{i}/{len(new_timestamps)}]: {start_time} ({seconds_until:.0f}s from now)")
                    
                    results = self.process_single_timestamp(period_info, processed_markets)
                    
                    if results:
                        processed_timestamps.add(start_time)
                    
                    # Small delay between processing new timestamps
                    if i < len(new_timestamps):
                        time.sleep(2)
            else:
                logger.info("No new valid timestamps found in this scan")
            
            # Log current stats
            logger.info(f"Total known timestamps: {len(all_known_timestamps)}")
            logger.info(f"Total processed timestamps: {len(processed_timestamps)}")
            logger.info(f"Pending timestamps (not yet processed): {len(all_known_timestamps - processed_timestamps)}")
            
            # Update start_period for next scan (move forward 2 minutes)
            next_period = (datetime.now() + timedelta(minutes=2)).strftime("%Y-%m-%d %H:%M:00")
            start_period = next_period
            
            # Clear processed markets set periodically to prevent memory bloat
            if len(processed_markets) > 1000:
                logger.info("Clearing processed markets set")
                processed_markets.clear()
            
            # Periodic summary
            if loop_count % 5 == 0:
                self._print_summary()
        
        logger.info("Production continuous mode ended")
    
    def run_continuous_mode_testing(self, start_period: Optional[str] = None, batch_size: int = 10):
        """
        TESTING CONTINUOUS MODE: Processes timestamps in batches with shorter wait times
        Useful for testing the continuous mode logic without waiting full 2 minutes
        
        Args:
            start_period: Starting timestamp to begin discovery
            batch_size: Number of timestamps to process per batch (default 10)
        """
        logger.info("=" * 50)
        logger.info("RUNNING IN TESTING CONTINUOUS MODE")
        logger.info("=" * 50)
        logger.info(f"Batch size: {batch_size} timestamps")
        logger.info("Wait time between scans: 1 minute")
        
        # Create scraping session
        self.session_id = self.db.create_scraping_session("continuous_test")
        self.current_mode = "continuous_test"
        
        # Create storage session if enabled
        if self.use_storage_manager and hasattr(self, 'storage'):
            self.storage.create_session(self.session_id, "continuous_test")
        
        if not start_period:
            # Round to nearest even minute for virtual events
            now = datetime.now()
            minute = now.minute
            if minute % 2 != 0:
                minute += 1
            start_period = now.replace(minute=minute, second=0).strftime("%Y-%m-%d %H:%M:%S")
        
        logger.info(f"Initial period: {start_period}")
        
        # Phase 1: Initial batch scrape
        periods = self.discover_available_timestamps(start_period, max_attempts=5)
        
        if not periods:
            logger.error("No periods retrieved during initial scrape, exiting...")
            return
        
        logger.info(f"Found {len(periods)} timestamps total")
        
        # Filter out negative timestamps
        valid_periods = []
        for period in periods:
            start_time = period.get("start_time")
            if not self.is_timestamp_negative(start_time):
                valid_periods.append(period)
        
        logger.info(f"Valid timestamps: {len(valid_periods)}")
        
        # Store all discovered timestamps
        all_known_timestamps = set()
        processed_timestamps = set()
        processed_markets = set()
        
        # Process only the first batch of valid timestamps initially
        initial_batch = valid_periods[:batch_size]
        remaining_timestamps = valid_periods[batch_size:]
        
        logger.info(f"Initial batch: Processing first {len(initial_batch)} valid timestamps")
        logger.info(f"Remaining valid timestamps: {len(remaining_timestamps)}")
        
        # Process initial batch
        for i, period_info in enumerate(initial_batch, 1):
            if not self.running:
                break
            
            start_time = period_info.get("start_time")
            all_known_timestamps.add(start_time)
            
            logger.info(f"Initial batch [{i}/{len(initial_batch)}]: Processing timestamp {start_time}")
            
            results = self.process_single_timestamp(period_info, processed_markets)
            
            if results:
                processed_timestamps.add(start_time)
            
            # Small delay between timestamps
            if i < len(initial_batch):
                time.sleep(2)
        
        logger.info(f"Initial batch complete. Processed {len(processed_timestamps)}/{len(initial_batch)} valid timestamps")
        
        # Phase 2: Continuous monitoring with 1-minute intervals
        logger.info("=" * 50)
        logger.info("Phase 2: Entering testing continuous mode")
        logger.info(f"Will check for new timestamps every 1 minute")
        logger.info(f"Will process up to {batch_size} new valid timestamps per scan")
        logger.info("=" * 50)
        
        consecutive_errors = 0
        max_consecutive_errors = 5
        loop_count = 0
        
        while self.running and len(processed_timestamps) < len(all_known_timestamps) + batch_size:
            loop_count += 1
            self.stats["continuous_scan_cycles"] += 1
            
            # Wait 1 minute before next scan (shorter for testing)
            logger.info(f"\nWaiting 1 minute before scan #{loop_count}...")
            for remaining in range(60, 0, -1):
                if not self.running:
                    break
                if remaining % 15 == 0:  # Log every 15 seconds
                    logger.info(f"Next scan in {remaining} seconds...")
                time.sleep(1)
            
            if not self.running:
                break
            
            logger.info(f"\n{'='*40}")
            logger.info(f"Scan #{loop_count}: Checking for new timestamps")
            logger.info(f"{'='*40}")
            
            # Discover current available timestamps
            current_periods = self.discover_available_timestamps(start_period, max_attempts=3)
            
            if not current_periods:
                consecutive_errors += 1
                logger.warning(f"No periods found (error {consecutive_errors}/{max_consecutive_errors})")
                
                if consecutive_errors >= max_consecutive_errors:
                    logger.error("Too many consecutive errors, stopping...")
                    break
                
                continue
            
            consecutive_errors = 0
            
            # Find new valid timestamps that weren't in our known set
            current_timestamps = set()
            new_timestamps = []
            
            for period_info in current_periods:
                start_time = period_info.get("start_time")
                current_timestamps.add(start_time)
                
                # Check if this is a new timestamp and not negative
                if start_time not in all_known_timestamps and not self.is_timestamp_negative(start_time):
                    new_timestamps.append(period_info)
                    all_known_timestamps.add(start_time)
                    self.stats["new_timestamps_discovered"] += 1
            
            # Process new valid timestamps (up to batch_size)
            if new_timestamps:
                logger.info(f"Found {len(new_timestamps)} new valid timestamp(s)!")
                
                # Take only the first batch_size new timestamps
                timestamps_to_process = new_timestamps[:batch_size]
                
                if len(new_timestamps) > batch_size:
                    logger.info(f"Processing first {batch_size} of {len(new_timestamps)} new valid timestamps")
                
                for i, period_info in enumerate(timestamps_to_process, 1):
                    if not self.running:
                        break
                    
                    start_time = period_info.get("start_time")
                    seconds_until = self.calculate_seconds_until_match(start_time)
                    
                    logger.info(f"New timestamp [{i}/{len(timestamps_to_process)}]: {start_time} ({seconds_until:.0f}s from now)")
                    
                    results = self.process_single_timestamp(period_info, processed_markets)
                    
                    if results:
                        processed_timestamps.add(start_time)
                    
                    # Small delay between processing new timestamps
                    if i < len(timestamps_to_process):
                        time.sleep(2)
                
                # Log if we have more timestamps waiting
                if len(new_timestamps) > batch_size:
                    logger.info(f"{len(new_timestamps) - batch_size} new valid timestamp(s) will be processed in future scans")
            else:
                logger.info("No new valid timestamps found in this scan")
            
            # Log current stats
            logger.info(f"Total known timestamps: {len(all_known_timestamps)}")
            logger.info(f"Total processed timestamps: {len(processed_timestamps)}")
            logger.info(f"Pending timestamps: {len(all_known_timestamps - processed_timestamps)}")
            
            # Update start_period for next scan (move forward 2 minutes)
            next_period = (datetime.now() + timedelta(minutes=2)).strftime("%Y-%m-%d %H:%M:00")
            start_period = next_period
            
            # Clear processed markets set periodically
            if len(processed_markets) > 1000:
                logger.info("Clearing processed markets set")
                processed_markets.clear()
        
        if len(processed_timestamps) >= len(all_known_timestamps):
            logger.info("All known valid timestamps have been processed!")
        elif not self.running:
            logger.info("Testing continuous mode stopped by user")
        
        self._print_summary()
        logger.info("Testing continuous mode ended")
    
    def run_timetesting_mode(self, start_period: Optional[str] = None, target_seconds_before_match: int = 30, max_timestamps_to_try: int = 10):
        """
        Run scraper in timetesting mode - monitor timestamps and process when countdown reaches target,
        skipping to next timestamp if target is missed or timestamp becomes negative
        
        Args:
            start_period: Starting timestamp to begin discovery
            target_seconds_before_match: Target seconds before match start to begin scraping (default 30)
            max_timestamps_to_try: Maximum number of timestamps to try before giving up (default 10)
        """
        logger.info("=" * 50)
        logger.info("RUNNING IN TIMETESTING MODE")
        logger.info("=" * 50)
        logger.info(f"Target: Start scraping when match is {target_seconds_before_match} seconds from starting")
        logger.info(f"Will try up to {max_timestamps_to_try} timestamps if target is missed")
        
        # Create scraping session
        self.session_id = self.db.create_scraping_session("timetesting")
        self.current_mode = "timetesting"
        
        # Create storage session if enabled
        if self.use_storage_manager and hasattr(self, 'storage'):
            self.storage.create_session(self.session_id, "timetesting")
        
        self.stats["target_time_before_match"] = target_seconds_before_match
        
        if not start_period:
            # Round to nearest even minute for virtual events
            now = datetime.now()
            minute = now.minute
            if minute % 2 != 0:
                minute += 1
            start_period = now.replace(minute=minute, second=0).strftime("%Y-%m-%d %H:%M:%S")
        
        logger.info(f"Initial period: {start_period}")
        
        timestamp_index = 0
        successful_scrape = False
        skipped_timestamps = []
        
        while timestamp_index < max_timestamps_to_try and not successful_scrape and self.running:
            # Discover available timestamps (refresh periodically)
            if timestamp_index == 0 or timestamp_index % 3 == 0:
                periods = self.discover_available_timestamps(start_period)
                if not periods:
                    logger.error("No periods retrieved after discovery, exiting...")
                    return
                
                # Filter out negative timestamps from the list
                valid_periods = []
                for period in periods:
                    start_time = period.get("start_time")
                    if not self.is_timestamp_negative(start_time):
                        valid_periods.append(period)
                
                logger.info(f"Found {len(valid_periods)} valid timestamps out of {len(periods)} total")
                periods = valid_periods
                
                if not periods:
                    logger.error("No valid timestamps found (all are negative), exiting...")
                    return
            
            # Get the current timestamp to try
            if timestamp_index >= len(periods):
                logger.warning(f"Reached end of available timestamps (tried {timestamp_index}, have {len(periods)})")
                logger.info("Refreshing timestamp list...")
                timestamp_index = 0
                continue
            
            target_timestamp = periods[timestamp_index]
            start_time = target_timestamp.get("start_time")
            
            self.stats["timestamps_monitored"] += 1
            logger.info(f"\n[{timestamp_index + 1}/{max_timestamps_to_try}] Monitoring timestamp: {start_time}")
            
            # Calculate initial time until match
            seconds_until = self.calculate_seconds_until_match(start_time)
            
            # Check if this timestamp is already negative (shouldn't happen since we filtered, but double-check)
            if seconds_until < 0:
                logger.warning(f"  ⏭️ Timestamp is already negative! ({seconds_until:.0f}s) - skipping")
                self.stats["timestamps_skipped_negative"] += 1
                skipped_timestamps.append({
                    "timestamp": start_time,
                    "reason": "negative_time",
                    "seconds_until": seconds_until
                })
                timestamp_index += 1
                continue
            
            # Check if this timestamp is already too late (past target)
            if seconds_until < target_seconds_before_match:
                logger.warning(f"  ⏭️ Target time ({target_seconds_before_match}s) has already passed! Current: {seconds_until:.0f}s")
                logger.warning(f"  Skipping to next timestamp")
                self.stats["timestamps_skipped_missed_target"] += 1
                skipped_timestamps.append({
                    "timestamp": start_time,
                    "reason": "target_already_passed",
                    "seconds_until": seconds_until
                })
                timestamp_index += 1
                continue
            
            # Check if this timestamp is too far in the future (optional)
            if seconds_until > 600:  # More than 10 minutes away
                logger.info(f"  ⏰ Timestamp is {seconds_until:.0f}s away (more than 10 minutes)")
                proceed = input("  Continue monitoring this timestamp? (y/n, default y): ").strip().lower()
                if proceed == 'n':
                    logger.info("  Skipping to next timestamp")
                    skipped_timestamps.append({
                        "timestamp": start_time,
                        "reason": "user_skipped",
                        "seconds_until": seconds_until
                    })
                    timestamp_index += 1
                    continue
            
            logger.info(f"  Current time until match: {seconds_until:.0f} seconds")
            logger.info(f"  Will start scraping when countdown reaches {target_seconds_before_match} seconds")
            
            # Monitor this timestamp until target is reached or missed
            last_logged = None
            check_interval = 1  # Check every second
            monitoring_active = True
            target_reached = False
            
            while monitoring_active and self.running:
                current_seconds_until = self.calculate_seconds_until_match(start_time)
                
                # Check if timestamp became negative during monitoring
                if current_seconds_until < 0:
                    logger.warning(f"  ⏭️ Timestamp became negative during monitoring! ({current_seconds_until:.0f}s)")
                    logger.warning("  Skipping to next timestamp")
                    self.stats["timestamps_skipped_negative"] += 1
                    skipped_timestamps.append({
                        "timestamp": start_time,
                        "reason": "became_negative",
                        "seconds_until": current_seconds_until
                    })
                    monitoring_active = False
                    break
                
                # Log significant milestones (every 10 seconds or when target is close)
                if last_logged is None or abs(current_seconds_until - last_logged) >= 10 or current_seconds_until <= target_seconds_before_match + 5:
                    logger.info(f"  Countdown: {current_seconds_until:.0f} seconds until match")
                    last_logged = current_seconds_until
                
                # Check if we've reached the target time
                if current_seconds_until <= target_seconds_before_match:
                    logger.info(f"  ✓ TARGET REACHED! Match in {current_seconds_until:.0f} seconds (target: {target_seconds_before_match}s)")
                    logger.info("  Starting scrape now!")
                    target_reached = True
                    monitoring_active = False
                    break
                
                # Check if we missed the target (shouldn't happen with proper monitoring, but just in case)
                if current_seconds_until < target_seconds_before_match - 5:  # More than 5 seconds past target
                    logger.warning(f"  ⏭️ Target missed! Current: {current_seconds_until:.0f}s, Target: {target_seconds_before_match}s")
                    logger.warning("  Skipping to next timestamp")
                    self.stats["timestamps_skipped_missed_target"] += 1
                    skipped_timestamps.append({
                        "timestamp": start_time,
                        "reason": "target_missed",
                        "seconds_until": current_seconds_until
                    })
                    monitoring_active = False
                    break
                
                # Check if we're going backwards (time increased - possible if timestamp changed)
                if current_seconds_until > seconds_until + 5:  # More than 5 second increase
                    logger.warning(f"  ⚠ Time anomaly detected: countdown increased from {seconds_until:.0f}s to {current_seconds_until:.0f}s")
                    logger.warning("  This might indicate the timestamp data changed")
                    proceed = input("  Continue monitoring? (y/n): ").strip().lower()
                    if proceed != 'y':
                        logger.info("  Skipping to next timestamp")
                        skipped_timestamps.append({
                            "timestamp": start_time,
                            "reason": "time_anomaly",
                            "seconds_until": current_seconds_until
                        })
                        monitoring_active = False
                        break
                
                seconds_until = current_seconds_until
                time.sleep(check_interval)
            
            if not self.running:
                logger.info("Scraping cancelled during monitoring")
                return
            
            if target_reached:
                # Final time check
                final_seconds_until = self.calculate_seconds_until_match(start_time)
                logger.info(f"Final check: Match in {final_seconds_until:.0f} seconds")
                
                # Process the single timestamp
                processed_markets = set()
                
                # Record start time for performance measurement
                scrape_start_time = datetime.now()
                
                results = self.process_single_timestamp(target_timestamp, processed_markets)
                
                # Calculate total scrape duration
                scrape_duration = (datetime.now() - scrape_start_time).total_seconds()
                
                if results:
                    successful_scrape = True
                    self._display_timetesting_results(
                        start_time, 
                        target_seconds_before_match, 
                        final_seconds_until, 
                        scrape_duration, 
                        results,
                        skipped_timestamps
                    )
                else:
                    logger.error(f"Failed to process timestamp {start_time}")
                    logger.info("Trying next timestamp...")
                    timestamp_index += 1
            else:
                # Target wasn't reached, move to next timestamp
                timestamp_index += 1
        
        if not successful_scrape:
            logger.error("=" * 50)
            logger.error("TIMETESTING FAILED")
            logger.error("=" * 50)
            logger.error(f"Tried {timestamp_index} timestamps but could not successfully scrape at target time {target_seconds_before_match}s")
            if skipped_timestamps:
                logger.error("Skipped timestamps:")
                for skip in skipped_timestamps:
                    logger.error(f"  - {skip['timestamp']}: {skip['reason']} (was at {skip['seconds_until']:.0f}s)")
        
        self._print_summary()
    
    def _display_timetesting_results(self, start_time: str, target_seconds: int, 
                                     final_seconds_until: float, scrape_duration: float, 
                                     results: List[MatchData], skipped_timestamps: List[Dict]):
        """Display detailed results for timetesting mode"""
        logger.info("=" * 50)
        logger.info("TIMETESTING RESULTS")
        logger.info("=" * 50)
        logger.info(f"Target timestamp: {start_time}")
        logger.info(f"Target seconds before match: {target_seconds}")
        logger.info(f"Actual seconds before match when scrape started: {final_seconds_until:.1f}")
        logger.info(f"Total scrape duration: {scrape_duration:.2f} seconds")
        logger.info(f"Matches found: {len(results)}")
        logger.info(f"Markets fetched: {self.stats['total_markets_fetched']}")
        logger.info(f"API calls made: {self.stats['api_calls_made']}")
        
        # Calculate if we beat the target
        time_remaining_after_scrape = final_seconds_until - scrape_duration
        if time_remaining_after_scrape > 0:
            logger.info(f"✓ SUCCESS: Completed scrape {time_remaining_after_scrape:.1f} seconds before match start")
        else:
            logger.warning(f"⚠ WARNING: Scrape completed {abs(time_remaining_after_scrape):.1f} seconds AFTER match start")
        
        # Show skipped timestamps if any
        if skipped_timestamps:
            logger.info(f"\nSkipped timestamps ({len(skipped_timestamps)}):")
            for skip in skipped_timestamps:
                logger.info(f"  - {skip['timestamp']}: {skip['reason']} (was at {skip['seconds_until']:.0f}s)")
        
        # Display matches found
        logger.info("\nMatches processed:")
        for i, match in enumerate(results, 1):
            logger.info(f"  {i}. {match.home_team} vs {match.away_team}")
            logger.info(f"     Markets collected: {len(match.odds)}/{len(self.available_markets)}")
    
    def _print_summary(self):
        """Print summary statistics including database and storage stats"""
        elapsed_time = None
        if self.stats["start_time"]:
            elapsed_time = datetime.now() - self.stats["start_time"]
        
        logger.info("=" * 50)
        logger.info("SCRAPER SUMMARY")
        logger.info("=" * 50)
        logger.info(f"Current Mode: {self.current_mode}")
        logger.info(f"Timestamps processed: {self.stats['total_timestamps_processed']}")
        logger.info(f"Matches processed: {self.stats['total_matches_processed']}")
        logger.info(f"Odds records to insert: {self.stats['total_odds_inserted']}")
        logger.info(f"Timestamps skipped (negative): {self.stats['timestamps_skipped_negative']}")
        logger.info(f"Timestamps skipped (<300s): {self.stats['timestamps_skipped_low_time']}")
        logger.info(f"Timestamps delayed (>350s): {self.stats['timestamps_skipped_future']}")
        logger.info(f"Timestamps skipped (missed target): {self.stats['timestamps_skipped_missed_target']}")
        logger.info(f"Timestamps monitored: {self.stats['timestamps_monitored']}")
        logger.info(f"Markets fetched: {self.stats['total_markets_fetched']}")
        logger.info(f"API calls made: {self.stats['api_calls_made']}")
        logger.info(f"Failed requests: {self.stats['failed_requests']}")
        logger.info(f"Continuous scan cycles: {self.stats['continuous_scan_cycles']}")
        logger.info(f"New timestamps discovered: {self.stats['new_timestamps_discovered']}")
        if self.stats.get("target_time_before_match", 0) > 0:
            logger.info(f"Target time before match: {self.stats['target_time_before_match']} seconds")
        if elapsed_time:
            logger.info(f"Elapsed time: {elapsed_time}")
        logger.info(f"Cache size: {len(self.cache)} entries")
        
        # Database stats
        try:
            db_stats = self.db.get_database_stats()
            logger.info("=" * 50)
            logger.info("DATABASE STATISTICS")
            logger.info("=" * 50)
            logger.info(f"Total matches in DB: {db_stats['total_matches']}")
            logger.info(f"Total odds records in DB: {db_stats['total_odds']}")
            logger.info(f"Unique markets: {db_stats['unique_markets']}")
            logger.info(f"Date range: {db_stats['date_range']}")
            logger.info(f"Database size: {db_stats['database_size_mb']} MB")
        except Exception as e:
            logger.error(f"Error getting database stats: {e}")
        
        # Storage manager stats if enabled
        if self.use_storage_manager and hasattr(self, 'storage'):
            try:
                storage_report = self.storage.get_session_structure_report()
                if storage_report:
                    logger.info("=" * 50)
                    logger.info("STORAGE DIRECTORY STATISTICS")
                    logger.info("=" * 50)
                    logger.info(f"Mode: {storage_report['mode_name']}")
                    logger.info(f"Session directory: {storage_report['session_dir']}")
                    logger.info(f"Total files saved: {storage_report['total_files']}")
                    logger.info(f"Total size: {storage_report['total_size_mb']} MB")
                    logger.info(f"Timestamps in session: {len(storage_report['timestamps'])}")
                    
                    for ts in storage_report['timestamps'][:3]:  # Show first 3 timestamps
                        logger.info(f"  {ts['name']}: {len(ts['matches'])} matches, {ts['files']} files, {ts['size_mb']} MB")
                    
                    if len(storage_report['timestamps']) > 3:
                        logger.info(f"  ... and {len(storage_report['timestamps']) - 3} more timestamps")
                
                # Show mode statistics
                mode_stats = self.storage.get_mode_statistics(self.current_mode)
                if mode_stats and self.current_mode in [self.storage.MODE_NAMES.get(k, k) for k in mode_stats['modes'].keys()]:
                    logger.info("=" * 50)
                    logger.info("MODE STATISTICS")
                    logger.info("=" * 50)
                    for mode_name, mode_data in mode_stats['modes'].items():
                        if mode_name == self.storage.MODE_NAMES.get(self.current_mode, self.current_mode):
                            logger.info(f"Mode: {mode_name}")
                            logger.info(f"  Total sessions: {mode_data['total_sessions']}")
                            logger.info(f"  Total files: {mode_data['total_files']}")
                            logger.info(f"  Total size: {mode_data['total_size_mb']} MB")
            except Exception as e:
                logger.error(f"Error getting storage stats: {e}")
        
        logger.info("=" * 50)
    
    def save_cache_to_file(self, filename: str = "odds_cache.json"):
        """Save current cache to a JSON file"""
        try:
            cache_data = {}
            for key, value in self.cache.items():
                cache_data[key] = [asdict(item) for item in value]
            
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            base, ext = os.path.splitext(filename)
            backup_filename = f"{base}_{timestamp}{ext}"
            
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(cache_data, f, indent=2, ensure_ascii=False)
            
            with open(backup_filename, 'w', encoding='utf-8') as f:
                json.dump(cache_data, f, indent=2, ensure_ascii=False)
            
            logger.info(f"Cache saved to {filename} and {backup_filename} with {len(self.cache)} entries")
            
        except Exception as e:
            logger.error(f"Error saving cache: {e}")
    
    def load_cache_from_file(self, filename: str = "odds_cache.json"):
        """Load cache from a JSON file"""
        if os.path.exists(filename):
            try:
                with open(filename, 'r', encoding='utf-8') as f:
                    cache_data = json.load(f)
                
                for key, items in cache_data.items():
                    self.cache[key] = [MatchData(**item) for item in items]
                
                logger.info(f"Cache loaded from {filename} with {len(self.cache)} entries")
            except Exception as e:
                logger.error(f"Error loading cache: {e}")
        else:
            logger.info("No existing cache file found, starting fresh")
    
    def close(self):
        """Clean up resources"""
        if hasattr(self, 'db'):
            self.db.close()
        
        # Save session summary if storage manager is enabled
        if self.use_storage_manager and hasattr(self, 'storage'):
            try:
                session_summary = {
                    'session_id': self.session_id,
                    'mode': self.current_mode,
                    'mode_name': self.storage.MODE_NAMES.get(self.current_mode, self.current_mode),
                    'start_time': self.stats['start_time'].isoformat() if self.stats['start_time'] else None,
                    'end_time': self.stats['end_time'].isoformat() if self.stats['end_time'] else None,
                    'statistics': self.stats,
                    'database_stats': self.db.get_database_stats() if hasattr(self, 'db') else {}
                }
                self.storage.save_session_summary(session_summary)
                
                # Generate and log final storage report
                storage_report = self.storage.get_session_structure_report()
                if storage_report:
                    logger.info(f"Storage session summary: {storage_report['total_files']} files, {storage_report['total_size_mb']} MB in mode: {storage_report['mode_name']}")
            except Exception as e:
                logger.error(f"Error saving session summary: {e}")


def get_user_input():
    """Get user input for mode selection and configuration"""
    print("\n" + "=" * 50)
    print("VIRTUAL ODDS SCRAPER")
    print("=" * 50)
    
    # Mode selection
    print("\nSelect mode:")
    print("1. Single Mode - Process ALL discovered timestamps once (no limit)")
    print("2. Testing Single Mode - Process first N timestamps (configurable)")
    print("3. Production Continuous Mode - Initial bulk scrape, then check for new timestamps every 2 minutes")
    print("4. Testing Continuous Mode - Process in batches of N with 1-minute waits (for testing)")
    print("5. Time Testing Mode - Monitor timestamps and scrape when countdown reaches X seconds")
    
    while True:
        choice = input("\nEnter your choice (1, 2, 3, 4, or 5): ").strip()
        if choice in ['1', '2', '3', '4', '5']:
            mode_map = {
                '1': 'single_all',
                '2': 'testing_single', 
                '3': 'continuous_prod',
                '4': 'continuous_test',
                '5': 'timetesting'
            }
            mode = mode_map[choice]
            break
        print("Invalid choice. Please enter 1, 2, 3, 4, or 5.")
    
    # Ask about storage manager
    print("\nStorage Manager Configuration:")
    print("This will create a deeply nested directory structure organized by mode:")
    print("  scraped_data/")
    print("  ├── single_mode_all_timestamps/")
    print("  │   └── session_1_20260304_143022/")
    print("  │       ├── timestamp_2026-03-04_14-30-00_round_456/")
    print("  │       │   ├── match_TeamA_vs_TeamB_.../")
    print("  │       │   │   └── markets/")
    print("  │       │   │       ├── market_1X2_143022.json")
    print("  │       │   │       └── ...")
    print("  │       │   └── ...")
    print("  │       └── session_metadata.json")
    print("  ├── testing_single_mode/")
    print("  ├── production_continuous_mode/")
    print("  ├── testing_continuous_mode/")
    print("  └── time_testing_mode/")
    
    use_storage_manager = True
    storage_choice = input("\nEnable storage manager with mode-based nested directories? (y/n, default y): ").strip().lower()
    if storage_choice == 'n':
        use_storage_manager = False
        print("Storage manager disabled")
    else:
        print("Storage manager enabled - data will be saved in mode-specific nested directories")
    
    # Configuration variables
    num_timestamps = 10
    batch_size = 10
    target_seconds = 30
    max_timestamps = 10
    
    # Mode-specific configuration
    if mode == 'testing_single':
        print("\nHow many timestamps would you like to process?")
        num_input = input("Enter number (press Enter for default 10): ").strip()
        if num_input:
            try:
                num_timestamps = int(num_input)
                print(f"Will process {num_timestamps} timestamps")
            except ValueError:
                print("Invalid number, using default 10")
    
    elif mode == 'continuous_test':
        print("\nTesting Continuous Mode Configuration")
        print("This mode will process timestamps in batches with 1-minute waits")
        batch_input = input(f"Enter batch size (press Enter for default {batch_size}): ").strip()
        if batch_input:
            try:
                batch_size = int(batch_input)
                print(f"Will process {batch_size} timestamps per batch")
            except ValueError:
                print(f"Invalid number, using default {batch_size}")
    
    elif mode == 'timetesting':
        print("\nTime Testing Mode Configuration")
        print("This mode will monitor timestamps and scrape when the countdown reaches X seconds")
        print(f"Default target: {target_seconds} seconds before match start")
        print("Enter a value between 1 and 350 seconds (or 0 to start immediately)")
        
        while True:
            target_input = input("Target seconds before match: ").strip()
            if not target_input:
                break
            try:
                target_seconds = int(target_input)
                if target_seconds < 0:
                    print("Target cannot be negative, using default 30")
                    target_seconds = 30
                elif target_seconds > 350:
                    print(f"Warning: {target_seconds} is very far from match start. Maximum recommended is 350s")
                    confirm = input("Continue anyway? (y/n): ").strip().lower()
                    if confirm == 'y':
                        break
                else:
                    break
            except ValueError:
                print("Invalid number, please try again")
        
        print("\nHow many timestamps should we try before giving up?")
        print("If a timestamp's target time is missed, we'll move to the next one")
        max_input = input(f"Enter number (press Enter for default {max_timestamps}): ").strip()
        if max_input:
            try:
                max_timestamps = int(max_input)
                print(f"Will try up to {max_timestamps} timestamps")
            except ValueError:
                print(f"Invalid number, using default {max_timestamps}")
        
        print(f"Will start scraping when match countdown reaches {target_seconds} seconds")
        print(f"Will try up to {max_timestamps} timestamps if target is missed")
    
    # Start time selection
    print("\nSelect start time:")
    print("1. Use current/rounded time")
    print("2. Specify custom start time")
    
    start_period = None
    while True:
        time_choice = input("\nEnter your choice (1 or 2): ").strip()
        if time_choice == '1':
            break
        elif time_choice == '2':
            print("\nEnter start time in format: YYYY-MM-DD HH:MM:SS")
            print("Example: 2026-03-02 13:36:00")
            custom_time = input("Start time: ").strip()
            try:
                datetime.strptime(custom_time, "%Y-%m-%d %H:%M:%S")
                start_period = custom_time
                break
            except ValueError:
                print("Invalid format. Please use YYYY-MM-DD HH:MM:SS")
        else:
            print("Invalid choice. Please enter 1 or 2.")
    
    # Cache file selection
    print("\nSelect cache file:")
    print("1. Use default (odds_cache.json)")
    print("2. Specify custom cache file")
    
    cache_file = "odds_cache.json"
    while True:
        cache_choice = input("\nEnter your choice (1 or 2): ").strip()
        if cache_choice == '1':
            break
        elif cache_choice == '2':
            custom_file = input("Cache filename: ").strip()
            if custom_file:
                cache_file = custom_file
                break
        else:
            print("Invalid choice. Please enter 1 or 2.")
    
    # Return appropriate values based on mode
    if mode == 'timetesting':
        return mode, start_period, cache_file, num_timestamps, target_seconds, max_timestamps, use_storage_manager
    elif mode == 'continuous_test':
        return mode, start_period, cache_file, batch_size, None, None, use_storage_manager
    else:
        return mode, start_period, cache_file, num_timestamps, None, None, use_storage_manager


def main():
    """Main execution function"""
    
    def signal_handler(sig, frame):
        logger.info("\n" + "=" * 50)
        logger.info("Received shutdown signal, stopping gracefully...")
        logger.info("=" * 50)
        scraper.running = False
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    logger.info("=" * 50)
    logger.info("Starting Virtual Odds Scraper")
    logger.info("=" * 50)
    
    # Get user input
    result = get_user_input()
    if len(result) == 7:  # Now includes storage manager setting
        if result[5] is not None:  # timetesting mode
            mode, start_period, cache_file, num_timestamps, target_seconds, max_timestamps, use_storage = result
        else:  # continuous_test mode
            mode, start_period, cache_file, batch_size, _, _, use_storage = result
            num_timestamps = batch_size
            target_seconds = None
            max_timestamps = None
    else:
        mode, start_period, cache_file, num_timestamps, _, _, use_storage = result
        target_seconds = None
        max_timestamps = None
    
    # Initialize scraper with database and optional storage manager
    scraper = VirtualOddsScraper(
        cache_ttl=3600,
        max_workers=1,
        db_path="odds_data.db",
        use_storage_manager=use_storage
    )
    
    scraper.stats["start_time"] = datetime.now()
    
    # Try to load existing cache
    scraper.load_cache_from_file(cache_file)
    
    try:
        if mode == 'single_all':
            scraper.run_single_mode_all_timestamps(start_period)
        elif mode == 'testing_single':
            scraper.run_testing_single_mode(start_period, num_timestamps)
        elif mode == 'continuous_prod':
            scraper.run_continuous_mode_production(start_period)
        elif mode == 'continuous_test':
            scraper.run_continuous_mode_testing(start_period, num_timestamps)
        else:  # timetesting mode
            scraper.run_timetesting_mode(start_period, target_seconds, max_timestamps)
            
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    finally:
        # Update scraping session if we have one
        if scraper.session_id:
            scraper.db.update_scraping_session(
                scraper.session_id,
                scraper.stats['total_timestamps_processed'],
                scraper.stats['total_matches_processed'],
                scraper.stats['total_odds_inserted'],
                'completed' if scraper.running else 'interrupted'
            )
        
        # Flush any remaining database batches
        logger.info("Flushing remaining database batches...")
        scraper.db.flush_batches()
        
        scraper.stats["end_time"] = datetime.now()
        scraper._print_summary()
        scraper.save_cache_to_file(cache_file)
        scraper.close()
        logger.info("Scraper shutdown complete")

if __name__ == "__main__":
    main()