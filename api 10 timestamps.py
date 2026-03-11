import requests
import time
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set
import logging
from cachetools import TTLCache
from dataclasses import dataclass, asdict
import os
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import signal
import sys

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

class VirtualOddsScraper:
    def __init__(self, cache_ttl: int = 3600, max_workers: int = 1):
        """
        Initialize the scraper with cache and configuration
        
        Args:
            cache_ttl: Time-to-live for cache in seconds (default 1 hour)
            max_workers: Maximum number of concurrent threads for API calls
        """
        # Cache for storing match data (TTL cache auto-expires entries)
        # Key format: f"{round_id}_{start_time}_{match_id}" for individual match-market combinations
        # Or we can store all matches for a timestamp under one key
        self.cache = TTLCache(maxsize=1000, ttl=cache_ttl)
        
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
            "failed_requests": 0,
            "start_time": None,
            "end_time": None,
            "api_calls_made": 0,
            "timestamps_skipped_low_time": 0,
            "timestamps_skipped_future": 0
        }
        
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
        This now handles multiple matches per timestamp
        
        Returns:
            List of MatchData objects (one per match per market)
        """
        start_time = period_info.get("start_time")
        round_id = period_info.get("round_id")
        
        if not start_time or not round_id:
            logger.warning(f"Invalid period info: {period_info}")
            return []
        
        # Check cache for this timestamp (all matches combined)
        cache_key = f"{round_id}_{start_time}"
        if cache_key in self.cache:
            logger.info(f"Timestamp {start_time} already in cache, skipping")
            return self.cache[cache_key]
        
        logger.info(f"Processing timestamp {start_time} (Round: {round_id})")
        
        # Dictionary to store all matches with their odds
        # Key: match_id, Value: dictionary of market data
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
        
        # Convert dictionary to list of MatchData objects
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
        
        if match_results:
            self.cache[cache_key] = match_results
            self.stats["total_timestamps_processed"] += 1
            self.stats["total_matches_processed"] += len(match_results)
            logger.info(f"Cached {len(match_results)} matches with {successful_markets}/{len(self.available_markets)} markets for {start_time}")
            
            # Log the teams found
            teams_found = [f"{m.home_team} vs {m.away_team}" for m in match_results]
            logger.info(f"Matches at {start_time}: {', '.join(teams_found)}")
        else:
            logger.warning(f"No results fetched for timestamp {start_time}")
        
        return match_results
    
    def run_single_mode(self, start_period: Optional[str] = None, num_timestamps: int = 10):
        """
        Run scraper in single mode - process the first N timestamps regardless of time
        
        Args:
            start_period: Starting timestamp to begin discovery
            num_timestamps: Number of timestamps to process (default 10)
        """
        logger.info("=" * 50)
        logger.info(f"RUNNING IN SINGLE MODE - Processing first {num_timestamps} timestamps")
        logger.info("=" * 50)
        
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
        
        # Take the first N timestamps to process (regardless of time)
        timestamps_to_process = periods[:num_timestamps]
        
        logger.info(f"Will process the first {len(timestamps_to_process)} timestamps:")
        for i, period in enumerate(timestamps_to_process, 1):
            start_time = period.get("start_time")
            seconds_until = self.calculate_seconds_until_match(start_time)
            logger.info(f"  {i}. {start_time} ({seconds_until:.0f} seconds from now)")
        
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
    
    def run_continuous_mode(self, start_period: Optional[str] = None):
        """
        Run scraper in continuous mode - monitor for new timestamps and process them when they enter the 300-350s window
        """
        logger.info("=" * 50)
        logger.info("RUNNING IN CONTINUOUS MODE")
        logger.info("=" * 50)
        
        if not start_period:
            # Start from current time
            start_period = datetime.now().strftime("%Y-%m-%d %H:%M:00")
        
        logger.info(f"Initial period: {start_period}")
        
        processed_timestamps = set()
        processed_markets = set()
        future_timestamps = {}  # Dict to store future timestamps with their ready time
        consecutive_errors = 0
        max_consecutive_errors = 5
        loop_count = 0
        
        while self.running:
            loop_count += 1
            logger.info(f"Starting scan loop #{loop_count}")
            
            # Discover available timestamps
            periods = self.discover_available_timestamps(start_period, max_attempts=3)
            
            if not periods:
                consecutive_errors += 1
                logger.warning(f"No periods found (error {consecutive_errors}/{max_consecutive_errors})")
                
                if consecutive_errors >= max_consecutive_errors:
                    logger.error("Too many consecutive errors, stopping...")
                    break
                
                wait_time = 30
                logger.info(f"Waiting {wait_time} seconds before retry...")
                time.sleep(wait_time)
                continue
            
            consecutive_errors = 0
            
            # Check each timestamp
            current_time = datetime.now()
            
            for period_info in periods:
                if not self.running:
                    break
                
                start_time = period_info.get("start_time")
                
                # Skip if already processed
                if start_time in processed_timestamps:
                    continue
                
                seconds_until = self.calculate_seconds_until_match(start_time)
                
                # If timestamp is within processing window (300-350s), process it now
                if 300 <= seconds_until <= 350:
                    logger.info(f"Timestamp {start_time} is now in processing window ({seconds_until:.0f}s)")
                    results = self.process_single_timestamp(period_info, processed_markets)
                    if results:
                        processed_timestamps.add(start_time)
                
                # If timestamp is in the future (>350s), store it for later
                elif seconds_until > 350:
                    if start_time not in future_timestamps:
                        ready_in = seconds_until - 350
                        ready_time = current_time + timedelta(seconds=ready_in)
                        future_timestamps[start_time] = {
                            "period_info": period_info,
                            "ready_time": ready_time,
                            "seconds_until": seconds_until
                        }
                        logger.debug(f"Stored future timestamp {start_time} - will be ready in {ready_in:.0f}s at {ready_time.strftime('%H:%M:%S')}")
                
                # Skip if already passed or too close
                else:
                    if seconds_until > -35:  # Only log if not already ended
                        logger.debug(f"Skipping {start_time} - {seconds_until:.0f}s (outside window)")
            
            # Check if any future timestamps are now ready
            current_time = datetime.now()
            ready_timestamps = []
            
            for start_time, info in list(future_timestamps.items()):
                if current_time >= info["ready_time"]:
                    ready_timestamps.append(info["period_info"])
                    del future_timestamps[start_time]
            
            # Process any newly ready timestamps
            for period_info in ready_timestamps:
                if not self.running:
                    break
                
                start_time = period_info.get("start_time")
                seconds_until = self.calculate_seconds_until_match(start_time)
                
                if 300 <= seconds_until <= 350:
                    logger.info(f"Future timestamp {start_time} is now ready ({seconds_until:.0f}s)")
                    results = self.process_single_timestamp(period_info, processed_markets)
                    if results:
                        processed_timestamps.add(start_time)
            
            # Update start_period for next iteration
            next_period = (datetime.now() + timedelta(minutes=2)).strftime("%Y-%m-%d %H:%M:00")
            start_period = next_period
            
            # Clear processed markets set periodically
            if len(processed_markets) > 1000:
                logger.info("Clearing processed markets set")
                processed_markets.clear()
            
            # Periodic summary
            if loop_count % 5 == 0:
                self._print_summary()
                logger.info(f"Future timestamps waiting: {len(future_timestamps)}")
            
            # Wait before next scan (shorter wait to be more responsive)
            logger.info(f"Waiting 15 seconds before next scan (future timestamps waiting: {len(future_timestamps)})...")
            for _ in range(15):
                if not self.running:
                    break
                time.sleep(1)
    
    def _print_summary(self):
        """Print summary statistics"""
        elapsed_time = None
        if self.stats["start_time"]:
            elapsed_time = datetime.now() - self.stats["start_time"]
        
        logger.info("=" * 50)
        logger.info("SCRAPER SUMMARY")
        logger.info("=" * 50)
        logger.info(f"Timestamps processed: {self.stats['total_timestamps_processed']}")
        logger.info(f"Matches processed: {self.stats['total_matches_processed']}")
        logger.info(f"Timestamps skipped (<300s): {self.stats['timestamps_skipped_low_time']}")
        logger.info(f"Timestamps delayed (>350s): {self.stats['timestamps_skipped_future']}")
        logger.info(f"Markets fetched: {self.stats['total_markets_fetched']}")
        logger.info(f"API calls made: {self.stats['api_calls_made']}")
        logger.info(f"Failed requests: {self.stats['failed_requests']}")
        if elapsed_time:
            logger.info(f"Elapsed time: {elapsed_time}")
        logger.info(f"Cache size: {len(self.cache)} entries")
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

def get_user_input():
    """Get user input for mode selection and configuration"""
    print("\n" + "=" * 50)
    print("VIRTUAL ODDS SCRAPER")
    print("=" * 50)
    
    # Mode selection
    print("\nSelect mode:")
    print("1. Single Mode - Process first N timestamps regardless of time")
    print("2. Continuous Mode - Monitor and process timestamps as they enter the window")
    
    while True:
        choice = input("\nEnter your choice (1 or 2): ").strip()
        if choice in ['1', '2']:
            mode = 'single' if choice == '1' else 'continuous'
            break
        print("Invalid choice. Please enter 1 or 2.")
    
    # Number of timestamps to process (for single mode)
    num_timestamps = 10
    if mode == 'single':
        print("\nHow many timestamps would you like to process?")
        num_input = input("Enter number (press Enter for default 10): ").strip()
        if num_input:
            try:
                num_timestamps = int(num_input)
                print(f"Will process {num_timestamps} timestamps")
            except ValueError:
                print("Invalid number, using default 10")
    
    # Start time selection
    print("\nSelect start time:")
    print("1. Use current time")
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
    
    return mode, start_period, cache_file, num_timestamps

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
    mode, start_period, cache_file, num_timestamps = get_user_input()
    
    # Initialize scraper
    scraper = VirtualOddsScraper(
        cache_ttl=3600,
        max_workers=1
    )
    
    scraper.stats["start_time"] = datetime.now()
    
    # Try to load existing cache
    scraper.load_cache_from_file(cache_file)
    
    try:
        if mode == 'single':
            scraper.run_single_mode(start_period, num_timestamps)
        else:
            scraper.run_continuous_mode(start_period)
            
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    finally:
        scraper.stats["end_time"] = datetime.now()
        scraper._print_summary()
        scraper.save_cache_to_file(cache_file)
        logger.info("Scraper shutdown complete")

if __name__ == "__main__":
    main()