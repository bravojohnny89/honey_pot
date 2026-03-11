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
import threading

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
            "timestamps_skipped_future": 0,
            "target_time_before_match": 0,  # New stat for timetesting mode
            "timestamps_skipped_missed_target": 0,  # Timestamps skipped because target was missed
            "timestamps_monitored": 0,  # Total timestamps monitored
            "continuous_scan_cycles": 0,  # Number of scan cycles in continuous mode
            "new_timestamps_discovered": 0  # New timestamps found after initial scrape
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
        logger.info(f"Will process ALL {len(periods)} timestamps:")
        
        for i, period in enumerate(periods, 1):
            start_time = period.get("start_time")
            seconds_until = self.calculate_seconds_until_match(start_time)
            logger.info(f"  {i}. {start_time} ({seconds_until:.0f} seconds from now)")
        
        # Ask for confirmation before proceeding
        print(f"\nReady to process {len(periods)} timestamps.")
        proceed = input("Proceed with scraping? (y/n, default y): ").strip().lower()
        if proceed == 'n':
            logger.info("Scraping cancelled by user")
            return
        
        processed_timestamps = set()
        processed_markets = set()
        
        # Process ALL the discovered timestamps
        for i, period_info in enumerate(periods, 1):
            if not self.running:
                break
            
            start_time = period_info.get("start_time")
            
            if start_time in processed_timestamps:
                continue
            
            logger.info(f"Processing timestamp {i}/{len(periods)}: {start_time}")
            
            results = self.process_single_timestamp(period_info, processed_markets)
            
            if results:
                processed_timestamps.add(start_time)
            
            # Small delay between timestamps to avoid rate limiting
            if i < len(periods):
                time.sleep(2)
        
        logger.info(f"Completed processing {len(processed_timestamps)} out of {len(periods)} timestamps")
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
    
    def run_continuous_mode_production(self, start_period: Optional[str] = None):
        """
        PRODUCTION CONTINUOUS MODE: Initially scrapes ALL available timestamps,
        then periodically checks for and scrapes ONLY new timestamps every 2 minutes
        """
        logger.info("=" * 50)
        logger.info("RUNNING IN PRODUCTION CONTINUOUS MODE")
        logger.info("=" * 50)
        logger.info("Phase 1: Initial bulk scrape of ALL available timestamps")
        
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
        
        # Store all initially discovered timestamps
        all_known_timestamps = set()
        processed_timestamps = set()
        processed_markets = set()
        
        # Process ALL timestamps in the initial batch
        for i, period_info in enumerate(periods, 1):
            if not self.running:
                break
            
            start_time = period_info.get("start_time")
            all_known_timestamps.add(start_time)
            
            logger.info(f"Initial scrape [{i}/{len(periods)}]: Processing timestamp {start_time}")
            
            results = self.process_single_timestamp(period_info, processed_markets)
            
            if results:
                processed_timestamps.add(start_time)
            
            # Small delay between timestamps to avoid rate limiting
            if i < len(periods):
                time.sleep(2)
        
        logger.info(f"Initial bulk scrape complete. Processed {len(processed_timestamps)}/{len(periods)} timestamps")
        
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
            
            # Find new timestamps that weren't in our known set
            current_timestamps = set()
            new_timestamps = []
            
            for period_info in current_periods:
                start_time = period_info.get("start_time")
                current_timestamps.add(start_time)
                
                # Check if this is a new timestamp we haven't seen before
                if start_time not in all_known_timestamps:
                    new_timestamps.append(period_info)
                    all_known_timestamps.add(start_time)
                    self.stats["new_timestamps_discovered"] += 1
            
            # Process any new timestamps found
            if new_timestamps:
                logger.info(f"Found {len(new_timestamps)} new timestamp(s)!")
                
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
                logger.info("No new timestamps found in this scan")
            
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
        
        # Store all discovered timestamps
        all_known_timestamps = set()
        processed_timestamps = set()
        processed_markets = set()
        
        # Process only the first batch of timestamps initially
        initial_batch = periods[:batch_size]
        remaining_timestamps = periods[batch_size:]
        
        logger.info(f"Initial batch: Processing first {len(initial_batch)} timestamps")
        logger.info(f"Remaining timestamps: {len(remaining_timestamps)}")
        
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
        
        logger.info(f"Initial batch complete. Processed {len(processed_timestamps)}/{len(initial_batch)} timestamps")
        
        # Phase 2: Continuous monitoring with 1-minute intervals
        logger.info("=" * 50)
        logger.info("Phase 2: Entering testing continuous mode")
        logger.info(f"Will check for new timestamps every 1 minute")
        logger.info(f"Will process up to {batch_size} new timestamps per scan")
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
            
            # Find new timestamps that weren't in our known set
            current_timestamps = set()
            new_timestamps = []
            
            for period_info in current_periods:
                start_time = period_info.get("start_time")
                current_timestamps.add(start_time)
                
                # Check if this is a new timestamp we haven't seen before
                if start_time not in all_known_timestamps:
                    new_timestamps.append(period_info)
                    all_known_timestamps.add(start_time)
                    self.stats["new_timestamps_discovered"] += 1
            
            # Process new timestamps (up to batch_size)
            if new_timestamps:
                logger.info(f"Found {len(new_timestamps)} new timestamp(s)!")
                
                # Take only the first batch_size new timestamps
                timestamps_to_process = new_timestamps[:batch_size]
                
                if len(new_timestamps) > batch_size:
                    logger.info(f"Processing first {batch_size} of {len(new_timestamps)} new timestamps")
                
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
                    logger.info(f"{len(new_timestamps) - batch_size} new timestamp(s) will be processed in future scans")
            else:
                logger.info("No new timestamps found in this scan")
            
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
            logger.info("All known timestamps have been processed!")
        elif not self.running:
            logger.info("Testing continuous mode stopped by user")
        
        self._print_summary()
        logger.info("Testing continuous mode ended")
    
    def run_timetesting_mode(self, start_period: Optional[str] = None, target_seconds_before_match: int = 30, max_timestamps_to_try: int = 10):
        """
        Run scraper in timetesting mode - monitor timestamps and process when countdown reaches target,
        skipping to next timestamp if target is missed
        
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
                logger.info(f"Found {len(periods)} timestamps in schedule")
            
            # Get the current timestamp to try
            if timestamp_index >= len(periods):
                logger.warning(f"Reached end of available timestamps (tried {timestamp_index}, have {len(periods)})")
                logger.info("Refreshing timestamp list...")
                periods = self.discover_available_timestamps(start_period)
                if not periods:
                    logger.error("No periods found after refresh, exiting...")
                    return
                timestamp_index = 0
            
            target_timestamp = periods[timestamp_index]
            start_time = target_timestamp.get("start_time")
            
            self.stats["timestamps_monitored"] += 1
            logger.info(f"\n[{timestamp_index + 1}/{max_timestamps_to_try}] Monitoring timestamp: {start_time}")
            
            # Calculate initial time until match
            seconds_until = self.calculate_seconds_until_match(start_time)
            
            # Check if this timestamp is already too late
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
                
                # Check if we missed the target (match started or passed target without reaching)
                if current_seconds_until < 0:
                    logger.warning(f"  ⏭️ Match has already started! ({abs(current_seconds_until):.0f} seconds ago)")
                    logger.warning("  Target missed - skipping to next timestamp")
                    self.stats["timestamps_skipped_missed_target"] += 1
                    skipped_timestamps.append({
                        "timestamp": start_time,
                        "reason": "match_started",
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
        return mode, start_period, cache_file, num_timestamps, target_seconds, max_timestamps
    elif mode == 'continuous_test':
        return mode, start_period, cache_file, batch_size, None, None
    else:
        return mode, start_period, cache_file, num_timestamps, None, None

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
    if len(result) == 6:  # timetesting mode returns 6 values
        mode, start_period, cache_file, num_timestamps, target_seconds, max_timestamps = result
    else:  # other modes return 4 values
        mode, start_period, cache_file, num_timestamps, _, _ = result
        target_seconds = None
        max_timestamps = None
    
    # Initialize scraper
    scraper = VirtualOddsScraper(
        cache_ttl=3600,
        max_workers=1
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
            scraper.run_continuous_mode_testing(start_period, num_timestamps)  # num_timestamps is used as batch_size
        else:  # timetesting mode
            scraper.run_timetesting_mode(start_period, target_seconds, max_timestamps)
            
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    finally:
        scraper.stats["end_time"] = datetime.now()
        scraper._print_summary()
        scraper.save_cache_to_file(cache_file)
        logger.info("Scraper shutdown complete")

if __name__ == "__main__":
    main()