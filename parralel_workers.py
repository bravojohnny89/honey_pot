import requests
import time
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set, Tuple
import logging
from cachetools import TTLCache
from dataclasses import dataclass, asdict, field
import os
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import signal
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed, ProcessPoolExecutor
from threading import Lock, Event, Semaphore
import queue
from enum import Enum
import multiprocessing
from collections import defaultdict
import random

# Configure logging with UTF-8 encoding for file handler and safe console output
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('virtual_odds_scraper.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# Worker-specific loggers
timestamp_logger = logging.getLogger('timestamp_worker')
match_discovery_logger = logging.getLogger('match_discovery')
match_worker_logger = logging.getLogger('match_worker')
market_logger = logging.getLogger('market_worker')

@dataclass
class MarketOdds:
    """Represents odds for a single market"""
    market_name: str
    market_data: dict
    fetched_at: str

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
    markets_fetched: int = 0
    markets_total: int = 0
    
    def is_complete(self) -> bool:
        """Check if all markets have been fetched"""
        return self.markets_fetched >= self.markets_total

@dataclass
class TimestampJob:
    """Represents a timestamp to be processed"""
    round_id: str
    start_time: str
    period_info: dict
    created_at: str
    status: str = "pending"  # pending, processing, completed, failed

@dataclass
class MatchJob:
    """Represents a match to be processed"""
    match_id: str
    round_id: str
    start_time: str
    home_team: str
    away_team: str
    end_time: str = ""
    status: str = "pending"  # pending, processing, completed, failed
    markets_total: int = 0
    markets_completed: int = 0
    markets_data: Dict[str, dict] = field(default_factory=dict)
    created_at: str = field(default_factory=lambda: datetime.now().isoformat())
    priority: int = 0  # Higher priority = process first

class WorkerType(Enum):
    TIMESTAMP = "timestamp"
    MATCH_DISCOVERY = "match_discovery"
    MARKET = "market"

class RateLimiter:
    """Rate limiter for API calls"""
    def __init__(self, max_calls_per_second: int = 10):
        self.max_calls_per_second = max_calls_per_second
        self.calls = []
        self.lock = Lock()
    
    def acquire(self):
        """Acquire permission to make an API call"""
        with self.lock:
            now = time.time()
            # Remove calls older than 1 second
            self.calls = [t for t in self.calls if now - t < 1.0]
            
            if len(self.calls) >= self.max_calls_per_second:
                # Calculate sleep time
                sleep_time = 1.0 - (now - self.calls[0])
                if sleep_time > 0:
                    time.sleep(sleep_time)
                # Refresh the list
                self.calls = [t for t in self.calls if now - t < 1.0]
            
            self.calls.append(now)

class VirtualOddsScraper:
    def __init__(self, 
                 cache_ttl: int = 3600, 
                 timestamp_workers: int = 2,
                 match_discovery_workers: int = 3,
                 market_workers: int = 10,
                 batch_size: int = 5,
                 rate_limit: int = 20):
        """
        Initialize the scraper with multi-level worker architecture
        
        Args:
            cache_ttl: Time-to-live for cache in seconds
            timestamp_workers: Number of workers to discover timestamps
            match_discovery_workers: Number of workers to discover matches in timestamps
            market_workers: Number of workers to fetch market odds
            batch_size: Number of markets to fetch in parallel per worker
            rate_limit: Maximum API calls per second
        """
        # Cache for storing match data
        self.cache = TTLCache(maxsize=1000, ttl=cache_ttl)
        
        # List of all available markets
        self.available_markets = [
            "1X2", "GG", "DC", "TG15", "TG25", "TG35", "1X2OU15", "1X2OU25",
            "1X2OU35", "1X2OU45", "1X2OU55", "CS", "HS", "DCH", "H1X2", "1X2G",
            "DR", "FTS", "HGG", "HX1", "HX2", "MG", "T1G", "T1OU15", "T2G",
            "T2OU15", "TFG", "TG", "TGOE"
        ]
        
        # Shuffle markets for better load distribution
        random.shuffle(self.available_markets)
        
        # Base API URL
        self.base_url = "https://odibets.com/pxy/virtuals"
        
        # Headers with rotation for better performance
        self.headers_list = [
            {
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
            },
            # Add variations of user agents for better distribution
            {
                "accept": "application/json, text/plain, */*",
                "accept-encoding": "gzip, deflate, br",
                "accept-language": "en-US,en;q=0.9",
                "authorization": "Bearer",
                "content-type": "application/json",
                "referer": "https://odibets.com/odileague",
                "sec-ch-ua": '"Google Chrome";v="145", "Chromium";v="145", "Not:A-Brand";v="99"',
                "sec-ch-ua-mobile": "?0",
                "sec-ch-ua-platform": '"Windows"',
                "sec-fetch-dest": "empty",
                "sec-fetch-mode": "cors",
                "sec-fetch-site": "same-origin",
                "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36",
                "x-odi-key": "aWRM2EDN0IzN3EjK1QTMqUWbvJHaDpyc39GZul2VqYTZ1NWZxlDdtNWOz1GZsF2NpJzbwQXN0zc="
            }
        ]
        
        self.current_header = 0
        
        # Worker configuration
        self.timestamp_workers = timestamp_workers
        self.match_discovery_workers = match_discovery_workers
        self.market_workers = market_workers
        self.batch_size = batch_size
        self.rate_limiter = RateLimiter(rate_limit)
        
        # Thread-safe collections
        self.timestamp_queue = queue.Queue()
        self.match_discovery_queue = queue.Queue()
        self.match_queue = queue.PriorityQueue()  # Priority queue for matches
        self.market_queue = queue.Queue()
        self.results_lock = Lock()
        self.stats_lock = Lock()
        self.header_lock = Lock()
        
        # Job tracking
        self.active_timestamps: Dict[str, TimestampJob] = {}
        self.active_matches: Dict[str, MatchJob] = {}
        self.processed_markets: Set[str] = set()
        self.completed_matches: Set[str] = set()
        
        # Semaphores for controlling concurrency
        self.timestamp_semaphore = Semaphore(timestamp_workers * 2)
        self.match_discovery_semaphore = Semaphore(match_discovery_workers * 2)
        self.market_semaphore = Semaphore(market_workers * 3)
        
        # Control flags
        self.running = True
        self.pending_timestamps = Event()
        self.pending_match_discovery = Event()
        self.pending_matches = Event()
        self.pending_markets = Event()
        
        # Statistics
        self.stats = {
            "total_timestamps_discovered": 0,
            "total_timestamps_processed": 0,
            "total_matches_discovered": 0,
            "total_matches_processed": 0,
            "total_markets_fetched": 0,
            "failed_requests": 0,
            "start_time": None,
            "end_time": None,
            "api_calls_made": 0,
            "timestamps_skipped_low_time": 0,
            "timestamps_skipped_future": 0,
            "cache_hits": 0,
            "retry_count": 0,
            "avg_response_time": 0
        }
        
        # Create session pool for better performance
        self.session_pool = []
        for i in range(market_workers * 2):
            self.session_pool.append(self._create_session())
        
        self.session_index = 0
        
    def _create_session(self) -> requests.Session:
        """Create a requests session with retry strategy and connection pooling"""
        session = requests.Session()
        
        retry_strategy = Retry(
            total=2,  # Reduced retries for speed
            backoff_factor=0.5,  # Shorter backoff
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
            raise_on_status=False
        )
        
        adapter = HTTPAdapter(
            max_retries=retry_strategy,
            pool_connections=50,  # Increased connection pool
            pool_maxsize=100,  # Increased max connections
            pool_block=False
        )
        
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        
        return session
    
    def _get_next_session(self) -> requests.Session:
        """Round-robin session selection for load balancing"""
        with self.header_lock:
            session = self.session_pool[self.session_index]
            self.session_index = (self.session_index + 1) % len(self.session_pool)
            return session
    
    def _get_next_headers(self) -> Dict:
        """Round-robin header selection"""
        with self.header_lock:
            headers = self.headers_list[self.current_header]
            self.current_header = (self.current_header + 1) % len(self.headers_list)
            return headers.copy()
    
    def _make_request_parallel(self, params_list: List[Dict], timeout: int = 10, worker_type: WorkerType = None) -> List[Optional[Dict]]:
        """
        Make multiple HTTP requests in parallel
        """
        results = [None] * len(params_list)
        
        def fetch_single(index, params):
            self.rate_limiter.acquire()
            session = self._get_next_session()
            headers = self._get_next_headers()
            
            with self.stats_lock:
                self.stats["api_calls_made"] += 1
            
            start_time = time.time()
            
            for attempt in range(2):  # Max 2 attempts for speed
                try:
                    response = session.get(
                        self.base_url,
                        headers=headers,
                        params=params,
                        timeout=timeout
                    )
                    response.raise_for_status()
                    
                    # Track response time
                    response_time = time.time() - start_time
                    with self.stats_lock:
                        self.stats["avg_response_time"] = (
                            self.stats["avg_response_time"] * 0.9 + response_time * 0.1
                        )
                    
                    return index, response.json()
                    
                except Exception as e:
                    if attempt == 1:  # Last attempt
                        with self.stats_lock:
                            self.stats["failed_requests"] += 1
                        worker_name = worker_type.value if worker_type else "unknown"
                        log_func = market_logger.warning if worker_type == WorkerType.MARKET else logger.warning
                        log_func(f"Request failed for {worker_name}: {e}")
                    else:
                        with self.stats_lock:
                            self.stats["retry_count"] += 1
                        time.sleep(0.1)  # Short delay before retry
            
            return index, None
        
        # Execute all requests in parallel using ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=len(params_list)) as executor:
            futures = [executor.submit(fetch_single, i, params) for i, params in enumerate(params_list)]
            
            for future in as_completed(futures):
                try:
                    index, result = future.result(timeout=timeout + 2)
                    results[index] = result
                except Exception as e:
                    logger.error(f"Parallel request error: {e}")
        
        return results
    
    def _make_request(self, params: Dict, timeout: int = 10, worker_type: WorkerType = None) -> Optional[Dict]:
        """
        Make a single HTTP request
        """
        self.rate_limiter.acquire()
        
        with self.stats_lock:
            self.stats["api_calls_made"] += 1
        
        session = self._get_next_session()
        headers = self._get_next_headers()
        worker_name = worker_type.value if worker_type else "unknown"
        start_time = time.time()
        
        for attempt in range(2):  # Reduced attempts for speed
            try:
                response = session.get(
                    self.base_url,
                    headers=headers,
                    params=params,
                    timeout=timeout
                )
                response.raise_for_status()
                
                # Track response time
                response_time = time.time() - start_time
                with self.stats_lock:
                    self.stats["avg_response_time"] = (
                        self.stats["avg_response_time"] * 0.9 + response_time * 0.1
                    )
                
                return response.json()
                
            except requests.exceptions.Timeout:
                log_func = timestamp_logger.warning if worker_type == WorkerType.TIMESTAMP else \
                           match_discovery_logger.warning if worker_type == WorkerType.MATCH_DISCOVERY else \
                           market_logger.warning
                log_func(f"Timeout on attempt {attempt + 1}/2 for {worker_name}: {params.get('period', 'N/A')}")
                if attempt == 0:
                    time.sleep(0.2)  # Short delay before retry
                with self.stats_lock:
                    self.stats["failed_requests"] += 1
                    
            except requests.exceptions.RequestException as e:
                log_func = timestamp_logger.warning if worker_type == WorkerType.TIMESTAMP else \
                           match_discovery_logger.warning if worker_type == WorkerType.MATCH_DISCOVERY else \
                           market_logger.warning
                log_func(f"Request error on attempt {attempt + 1}/2 for {worker_name}: {e}")
                if attempt == 0:
                    time.sleep(0.2)
                with self.stats_lock:
                    self.stats["failed_requests"] += 1
                    
            except Exception as e:
                log_func = timestamp_logger.error if worker_type == WorkerType.TIMESTAMP else \
                           match_discovery_logger.error if worker_type == WorkerType.MATCH_DISCOVERY else \
                           market_logger.error
                log_func(f"Unexpected error: {e}")
                with self.stats_lock:
                    self.stats["failed_requests"] += 1
                break
        
        return None
    
    # ==================== TIMESTAMP WORKERS (Level 1) ====================
    
    def timestamp_worker(self, worker_id: int):
        """
        Worker that discovers timestamps and queues them for match discovery
        """
        timestamp_logger.info(f"Timestamp Worker {worker_id} started")
        
        while self.running:
            try:
                # Get next timestamp job from queue with timeout
                try:
                    job = self.timestamp_queue.get(timeout=0.1)
                except queue.Empty:
                    continue
                
                if job is None:  # Poison pill for shutdown
                    timestamp_logger.info(f"Timestamp Worker {worker_id} received shutdown signal")
                    self.timestamp_queue.task_done()
                    break
                
                with self.timestamp_semaphore:
                    # Process the timestamp - just pass it to match discovery queue
                    timestamp_logger.info(f"Worker {worker_id} discovered timestamp: {job.start_time}")
                    
                    # Add to match discovery queue
                    self.match_discovery_queue.put(job)
                    self.pending_match_discovery.set()
                    
                    with self.stats_lock:
                        self.stats["total_timestamps_discovered"] += 1
                
                self.timestamp_queue.task_done()
                
            except Exception as e:
                timestamp_logger.error(f"Timestamp Worker {worker_id} error: {e}")
                if 'job' in locals():
                    self.timestamp_queue.task_done()
        
        timestamp_logger.info(f"Timestamp Worker {worker_id} stopped")
    
    # ==================== MATCH DISCOVERY WORKERS (Level 2) ====================
    
    def match_discovery_worker(self, worker_id: int):
        """
        Worker that discovers actual matches in a timestamp by making a Level 4 API call
        """
        match_discovery_logger.info(f"Match Discovery Worker {worker_id} started")
        
        while self.running:
            try:
                # Get next timestamp job from queue
                try:
                    job = self.match_discovery_queue.get(timeout=0.1)
                except queue.Empty:
                    continue
                
                if job is None:  # Poison pill for shutdown
                    match_discovery_logger.info(f"Match Discovery Worker {worker_id} received shutdown signal")
                    self.match_discovery_queue.task_done()
                    break
                
                with self.match_discovery_semaphore:
                    match_discovery_logger.info(f"Worker {worker_id} discovering matches for timestamp: {job.start_time}")
                    
                    # Make a Level 4 API call to get actual matches
                    matches = self._discover_matches_in_timestamp(job.start_time)
                    
                    if matches:
                        match_discovery_logger.info(f"Worker {worker_id} found {len(matches)} matches at {job.start_time}")
                        
                        # Create match jobs for each discovered match
                        for i, match_data in enumerate(matches):
                            match_job = MatchJob(
                                match_id=match_data.get("parent_match_id", ""),
                                round_id=job.round_id,
                                start_time=job.start_time,
                                home_team=match_data.get("home_team", ""),
                                away_team=match_data.get("away_team", ""),
                                end_time=match_data.get("end_time", ""),
                                markets_total=len(self.available_markets),
                                priority=len(matches) - i  # Earlier matches get higher priority
                            )
                            
                            with self.results_lock:
                                self.active_matches[match_job.match_id] = match_job
                            
                            # Use priority queue with negative priority for higher priority first
                            self.match_queue.put((-match_job.priority, match_job))
                            self.pending_matches.set()
                            
                            with self.stats_lock:
                                self.stats["total_matches_discovered"] += 1
                    else:
                        match_discovery_logger.warning(f"Worker {worker_id} found no matches at {job.start_time}")
                
                self.match_discovery_queue.task_done()
                
            except Exception as e:
                match_discovery_logger.error(f"Match Discovery Worker {worker_id} error: {e}")
                if 'job' in locals():
                    self.match_discovery_queue.task_done()
        
        match_discovery_logger.info(f"Match Discovery Worker {worker_id} stopped")
    
    def _discover_matches_in_timestamp(self, start_time: str) -> List[Dict]:
        """
        Make a Level 4 API call to discover actual matches at a timestamp
        Using "1X2" market as it's most likely to have all matches
        """
        params = {
            "competition_id": "1",
            "tab": "",
            "period": start_time,
            "sub_type_id": "1X2",  # Use 1X2 market to discover matches
            "level": "4",
            "platform": "desktop",
            "view": "odileague",
            "resource": "virtuals"
        }
        
        data = self._make_request(params, timeout=12, worker_type=WorkerType.MATCH_DISCOVERY)
        
        if data and data.get("status_code") == 200:
            matches = data.get("data", {}).get("matches", [])
            return matches
        return []
    
    # ==================== MATCH WORKERS (Level 3) ====================
    
    def match_worker(self, worker_id: int):
        """
        Worker that manages matches and batches market requests
        """
        match_worker_logger.info(f"Match Worker {worker_id} started")
        
        while self.running:
            try:
                # Get next match job from priority queue
                try:
                    priority, job = self.match_queue.get(timeout=0.1)
                except queue.Empty:
                    continue
                
                if job is None:  # Poison pill for shutdown
                    match_worker_logger.info(f"Match Worker {worker_id} received shutdown signal")
                    self.match_queue.task_done()
                    break
                
                job.status = "processing"
                
                match_worker_logger.info(f"Worker {worker_id} processing match: {job.home_team} vs {job.away_team} at {job.start_time}")
                
                # Process markets in batches for better parallelism
                all_markets = self.available_markets.copy()
                random.shuffle(all_markets)  # Shuffle for load distribution
                
                # Create batches
                market_batches = []
                for i in range(0, len(all_markets), self.batch_size):
                    batch = all_markets[i:i + self.batch_size]
                    market_batches.append(batch)
                
                # Process each batch
                for batch in market_batches:
                    if not self.running:
                        break
                    
                    # Create market jobs for this batch
                    batch_jobs = []
                    for market in batch:
                        market_key = f"{job.round_id}_{job.start_time}_{job.match_id}_{market}"
                        
                        # Skip if already processed
                        if market_key in self.processed_markets:
                            continue
                        
                        market_job = {
                            "match_id": job.match_id,
                            "round_id": job.round_id,
                            "start_time": job.start_time,
                            "market": market,
                            "market_key": market_key,
                            "home_team": job.home_team,
                            "away_team": job.away_team
                        }
                        batch_jobs.append(market_job)
                    
                    # Add batch to market queue
                    for market_job in batch_jobs:
                        self.market_queue.put(market_job)
                        self.pending_markets.set()
                
                # Wait for all markets to be fetched with timeout
                max_wait_time = 30  # Maximum seconds to wait for all markets
                wait_start = time.time()
                
                while self.running and job.markets_completed < job.markets_total:
                    if time.time() - wait_start > max_wait_time:
                        match_worker_logger.warning(f"Worker {worker_id} timeout waiting for markets for {job.home_team} vs {job.away_team}")
                        break
                    time.sleep(0.05)  # Short sleep for faster response
                
                if job.markets_completed >= job.markets_total:
                    # All markets fetched, create final MatchData
                    match_data = self._create_match_data(job)
                    
                    if match_data:
                        # Cache the result
                        cache_key = f"{job.round_id}_{job.start_time}"
                        with self.results_lock:
                            if cache_key not in self.cache:
                                self.cache[cache_key] = []
                            self.cache[cache_key].append(match_data)
                            self.completed_matches.add(job.match_id)
                            
                            # Update statistics
                            with self.stats_lock:
                                self.stats["total_matches_processed"] += 1
                                self.stats["total_markets_fetched"] += job.markets_completed
                        
                        match_worker_logger.info(f"Worker {worker_id} completed match: {job.home_team} vs {job.away_team} with {job.markets_completed}/{job.markets_total} markets")
                    
                    job.status = "completed"
                else:
                    match_worker_logger.warning(f"Worker {worker_id} match incomplete: {job.home_team} vs {job.away_team} - {job.markets_completed}/{job.markets_total} markets")
                    job.status = "failed"
                
                self.match_queue.task_done()
                
            except Exception as e:
                match_worker_logger.error(f"Match Worker {worker_id} error: {e}")
                if 'job' in locals():
                    self.match_queue.task_done()
        
        match_worker_logger.info(f"Match Worker {worker_id} stopped")
    
    def _create_match_data(self, job: MatchJob) -> Optional[MatchData]:
        """
        Create final MatchData object from completed match job
        """
        try:
            match_data = MatchData(
                match_id=job.match_id,
                round_id=job.round_id,
                home_team=job.home_team,
                away_team=job.away_team,
                start_time=job.start_time,
                end_time=job.end_time,
                competition_id="1",
                odds=job.markets_data,
                timestamp_captured=datetime.now().isoformat(),
                markets_fetched=job.markets_completed,
                markets_total=job.markets_total
            )
            
            return match_data
            
        except Exception as e:
            match_worker_logger.error(f"Error creating match data: {e}")
            return None
    
    # ==================== MARKET WORKERS (Level 4) ====================
    
    def market_worker(self, worker_id: int):
        """
        Worker that fetches individual market odds
        """
        market_logger.info(f"Market Worker {worker_id} started")
        
        # Cache for market responses to avoid duplicate requests
        local_cache = {}
        
        while self.running:
            try:
                # Get next market job from queue
                try:
                    job = self.market_queue.get(timeout=0.1)
                except queue.Empty:
                    continue
                
                if job is None:  # Poison pill for shutdown
                    market_logger.info(f"Market Worker {worker_id} received shutdown signal")
                    self.market_queue.task_done()
                    break
                
                with self.market_semaphore:
                    cache_key = f"{job['start_time']}_{job['market']}"
                    
                    # Check local cache first
                    if cache_key in local_cache:
                        market_logger.debug(f"Worker {worker_id} using cached response for {job['market']}")
                        result = local_cache[cache_key]
                    else:
                        market_logger.debug(f"Worker {worker_id} fetching market {job['market']} for match {job['match_id']}")
                        
                        # Fetch odds for this market
                        result = self._fetch_single_market(job["start_time"], job["market"])
                        
                        # Cache the result (limited size)
                        if len(local_cache) < 50:
                            local_cache[cache_key] = result
                    
                    if result and result.get("matches"):
                        # Find the specific match in the response
                        for match_data in result["matches"]:
                            if match_data.get("parent_match_id") == job["match_id"]:
                                # Found our match, update the match job
                                with self.results_lock:
                                    if job["match_id"] in self.active_matches:
                                        match_job = self.active_matches[job["match_id"]]
                                        
                                        # Store market data
                                        match_job.markets_data[job["market"]] = match_data
                                        match_job.markets_completed += 1
                                        
                                        # Update end_time if available
                                        if match_data.get("end_time") and not match_job.end_time:
                                            match_job.end_time = match_data.get("end_time", "")
                                        
                                        # Mark as processed
                                        self.processed_markets.add(job["market_key"])
                                        
                                        market_logger.info(f"Worker {worker_id} fetched {job['market']} for {job['home_team']} vs {job['away_team']} ({match_job.markets_completed}/{match_job.markets_total})")
                                break
                
                self.market_queue.task_done()
                
            except Exception as e:
                market_logger.error(f"Market Worker {worker_id} error: {e}")
                if 'job' in locals():
                    self.market_queue.task_done()
        
        market_logger.info(f"Market Worker {worker_id} stopped")
    
    def _fetch_single_market(self, period: str, market: str) -> Optional[Dict]:
        """
        Fetch odds for a specific market at a given period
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
        
        return self._make_request(params, timeout=8, worker_type=WorkerType.MARKET)  # Shorter timeout for speed
    
    # ==================== DISCOVERY AND COORDINATION ====================
    
    def discover_and_queue_timestamps_parallel(self, start_period: str, num_timestamps: int = 10):
        """
        Discover timestamps in parallel and queue them for processing
        """
        logger.info(f"Discovering timestamps starting from {start_period}")
        
        # Discover available timestamps with parallel attempts
        periods = self._discover_available_timestamps_parallel(start_period)
        
        if not periods:
            logger.error("No periods retrieved after discovery")
            return []
        
        # Take the first N timestamps
        timestamps_to_process = periods[:num_timestamps]
        
        logger.info(f"Found {len(periods)} timestamps, queuing first {len(timestamps_to_process)}")
        
        # Queue timestamp jobs in parallel
        def queue_job(period_info):
            start_time = period_info.get("start_time")
            round_id = period_info.get("round_id")
            
            if not start_time or not round_id:
                return None
            
            # Calculate time until match for logging
            seconds_until = self.calculate_seconds_until_match(start_time)
            
            # Create timestamp job
            job = TimestampJob(
                round_id=round_id,
                start_time=start_time,
                period_info=period_info,
                created_at=datetime.now().isoformat()
            )
            
            self.timestamp_queue.put(job)
            self.pending_timestamps.set()
            
            return (start_time, seconds_until)
        
        # Queue jobs in parallel
        with ThreadPoolExecutor(max_workers=min(10, len(timestamps_to_process))) as executor:
            results = list(executor.map(queue_job, timestamps_to_process))
        
        # Log the queued timestamps
        for i, result in enumerate(results, 1):
            if result:
                start_time, seconds_until = result
                logger.info(f"  {i}. {start_time} ({seconds_until:.0f} seconds from now)")
        
        return timestamps_to_process
    
    def _discover_available_timestamps_parallel(self, start_period: str, max_attempts: int = 5) -> List[Dict]:
        """
        Discover available timestamps by trying different start times in parallel
        """
        logger.info(f"Attempting to discover available timestamps starting from {start_period}")
        
        # Try multiple start times in parallel
        base_time = datetime.strptime(start_period, "%Y-%m-%d %H:%M:%S")
        
        # Generate candidate times
        candidate_times = [start_period]
        for attempt in range(1, max_attempts + 1):
            future_time = (base_time + timedelta(minutes=attempt * 2)).strftime("%Y-%m-%d %H:%M:%S")
            candidate_times.append(future_time)
        
        # Also try every 2 minutes for the next 30 minutes
        for minutes_ahead in range(2, 31, 2):
            test_time = (base_time + timedelta(minutes=minutes_ahead)).strftime("%Y-%m-%d %H:%M:%S")
            candidate_times.append(test_time)
        
        # Remove duplicates
        candidate_times = list(dict.fromkeys(candidate_times))
        
        # Fetch schedules in parallel
        def fetch_schedule(time_str):
            params = {
                "competition_id": "1",
                "tab": "",
                "period": time_str,
                "level": "3",
                "platform": "desktop",
                "view": "odileague",
                "resource": "virtuals"
            }
            
            data = self._make_request(params, timeout=10, worker_type=WorkerType.TIMESTAMP)
            
            if data and data.get("status_code") == 200:
                periods = data.get("data", {}).get("periods", [])
                if periods:
                    return periods
        
        # Execute in parallel
        with ThreadPoolExecutor(max_workers=min(10, len(candidate_times))) as executor:
            future_to_time = {executor.submit(fetch_schedule, time_str): time_str for time_str in candidate_times}
            
            for future in as_completed(future_to_time):
                time_str = future_to_time[future]
                try:
                    periods = future.result(timeout=12)
                    if periods:
                        logger.info(f"Found {len(periods)} timestamps at {time_str}")
                        return periods
                except Exception as e:
                    logger.debug(f"Error fetching {time_str}: {e}")
        
        logger.error("Could not find any available timestamps after multiple parallel attempts")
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
    
    # ==================== MAIN EXECUTION ====================
    
    def run_single_mode(self, start_period: Optional[str] = None, num_timestamps: int = 10):
        """
        Run scraper in single mode with worker architecture
        """
        logger.info("=" * 50)
        logger.info(f"RUNNING IN SINGLE MODE - Processing first {num_timestamps} timestamps")
        logger.info(f"Workers: TS={self.timestamp_workers}, MD={self.match_discovery_workers}, Market={self.market_workers}")
        logger.info(f"Batch size: {self.batch_size}, Rate limit: {self.rate_limiter.max_calls_per_second}/sec")
        logger.info("=" * 50)
        
        if not start_period:
            # Round to nearest even minute
            now = datetime.now()
            minute = now.minute
            if minute % 2 != 0:
                minute += 1
            start_period = now.replace(minute=minute, second=0).strftime("%Y-%m-%d %H:%M:%S")
        
        # Discover and queue timestamps in parallel
        timestamps = self.discover_and_queue_timestamps_parallel(start_period, num_timestamps)
        
        if not timestamps:
            logger.error("No timestamps to process, exiting...")
            return
        
        # Calculate total workers
        total_workers = self.timestamp_workers + self.match_discovery_workers + self.market_workers
        
        # Start worker threads with optimized pool size
        with ThreadPoolExecutor(max_workers=total_workers) as executor:
            futures = []
            
            # Start timestamp workers
            for i in range(self.timestamp_workers):
                futures.append(executor.submit(self.timestamp_worker, i))
            
            # Start match discovery workers
            for i in range(self.match_discovery_workers):
                futures.append(executor.submit(self.match_discovery_worker, i))
            
            # Start market workers
            for i in range(self.market_workers):
                futures.append(executor.submit(self.market_worker, i))
            
            # Wait for all timestamp jobs to be discovered (with timeout)
            start_wait = time.time()
            max_wait = 30
            
            while self.timestamp_queue.unfinished_tasks > 0 and time.time() - start_wait < max_wait:
                time.sleep(0.1)
            
            # Wait for all match discovery jobs to complete
            start_wait = time.time()
            max_wait = 60
            
            while self.match_discovery_queue.unfinished_tasks > 0 and time.time() - start_wait < max_wait:
                time.sleep(0.1)
            
            # Wait for all match and market jobs to complete
            logger.info("Waiting for all matches to be processed...")
            
            # Monitor progress
            last_processed = 0
            stall_count = 0
            
            while (self.match_queue.unfinished_tasks > 0 or self.market_queue.unfinished_tasks > 0) and self.running:
                time.sleep(1)
                
                # Check for stalls
                with self.stats_lock:
                    current_processed = self.stats["total_matches_processed"]
                
                if current_processed == last_processed:
                    stall_count += 1
                    if stall_count > 10:  # 10 seconds with no progress
                        logger.warning("Detected stall, forcing completion...")
                        break
                else:
                    stall_count = 0
                    last_processed = current_processed
                
                # Log progress every 5 seconds
                if int(time.time()) % 5 == 0:
                    with self.stats_lock:
                        logger.info(f"Progress: {self.stats['total_matches_processed']} matches completed, "
                                  f"{self.match_queue.qsize()} matches pending, "
                                  f"{self.market_queue.qsize()} markets pending")
            
            # Signal workers to stop (poison pills)
            for _ in range(self.timestamp_workers):
                self.timestamp_queue.put(None)
            for _ in range(self.match_discovery_workers):
                self.match_discovery_queue.put(None)
            for _ in range(self.market_workers):
                self.market_queue.put(None)
            
            # Wait for all futures to complete
            for future in futures:
                try:
                    future.result(timeout=2)
                except Exception as e:
                    logger.error(f"Worker error: {e}")
        
        self._print_summary()
    
    def run_continuous_mode(self, start_period: Optional[str] = None):
        """
        Run scraper in continuous mode - monitor for new timestamps
        """
        logger.info("=" * 50)
        logger.info("RUNNING IN CONTINUOUS MODE")
        logger.info(f"Workers: TS={self.timestamp_workers}, MD={self.match_discovery_workers}, Market={self.market_workers}")
        logger.info(f"Batch size: {self.batch_size}, Rate limit: {self.rate_limiter.max_calls_per_second}/sec")
        logger.info("=" * 50)
        
        if not start_period:
            start_period = datetime.now().strftime("%Y-%m-%d %H:%M:00")
        
        # Start worker threads
        total_workers = self.timestamp_workers + self.match_discovery_workers + self.market_workers
        with ThreadPoolExecutor(max_workers=total_workers) as executor:
            futures = []
            
            # Start timestamp workers
            for i in range(self.timestamp_workers):
                futures.append(executor.submit(self.timestamp_worker, i))
            
            # Start match discovery workers
            for i in range(self.match_discovery_workers):
                futures.append(executor.submit(self.match_discovery_worker, i))
            
            # Start market workers
            for i in range(self.market_workers):
                futures.append(executor.submit(self.market_worker, i))
            
            # Continuous monitoring loop
            consecutive_errors = 0
            max_consecutive_errors = 5
            loop_count = 0
            
            while self.running:
                loop_count += 1
                logger.info(f"Starting discovery loop #{loop_count}")
                
                # Discover available timestamps in parallel
                periods = self._discover_available_timestamps_parallel(start_period, max_attempts=2)
                
                if not periods:
                    consecutive_errors += 1
                    logger.warning(f"No periods found (error {consecutive_errors}/{max_consecutive_errors})")
                    
                    if consecutive_errors >= max_consecutive_errors:
                        logger.error("Too many consecutive errors, stopping...")
                        break
                    
                    wait_time = 15
                    logger.info(f"Waiting {wait_time} seconds before retry...")
                    time.sleep(wait_time)
                    continue
                
                consecutive_errors = 0
                
                # Queue new timestamps that are in the 300-350s window
                for period_info in periods:
                    start_time = period_info.get("start_time")
                    seconds_until = self.calculate_seconds_until_match(start_time)
                    
                    if 300 <= seconds_until <= 350:
                        # Check if already queued or processed
                        cache_key = f"{period_info.get('round_id')}_{start_time}"
                        if cache_key not in self.cache:
                            job = TimestampJob(
                                round_id=period_info.get("round_id"),
                                start_time=start_time,
                                period_info=period_info,
                                created_at=datetime.now().isoformat()
                            )
                            self.timestamp_queue.put(job)
                            self.pending_timestamps.set()
                            logger.info(f"Queued timestamp {start_time} ({seconds_until:.0f}s)")
                
                # Update start_period for next iteration
                next_period = (datetime.now() + timedelta(minutes=2)).strftime("%Y-%m-%d %H:%M:00")
                start_period = next_period
                
                # Periodic summary
                if loop_count % 5 == 0:
                    self._print_summary()
                    with self.stats_lock:
                        logger.info(f"Queue sizes - TS: {self.timestamp_queue.qsize()}, "
                                  f"MD: {self.match_discovery_queue.qsize()}, "
                                  f"Match: {self.match_queue.qsize()}, "
                                  f"Market: {self.market_queue.qsize()}")
                
                # Wait before next scan (shorter for continuous mode)
                logger.info(f"Waiting 10 seconds before next scan...")
                for _ in range(10):
                    if not self.running:
                        break
                    time.sleep(1)
            
            # Signal workers to stop
            for _ in range(self.timestamp_workers):
                self.timestamp_queue.put(None)
            for _ in range(self.match_discovery_workers):
                self.match_discovery_queue.put(None)
            for _ in range(self.market_workers):
                self.market_queue.put(None)
            
            # Wait for all futures to complete
            for future in futures:
                try:
                    future.result(timeout=2)
                except Exception as e:
                    logger.error(f"Worker error: {e}")
        
        self._print_summary()
    
    def _print_summary(self):
        """Print summary statistics"""
        elapsed_time = None
        if self.stats["start_time"]:
            elapsed_time = datetime.now() - self.stats["start_time"]
        
        logger.info("=" * 50)
        logger.info("SCRAPER SUMMARY")
        logger.info("=" * 50)
        logger.info(f"Timestamps discovered: {self.stats['total_timestamps_discovered']}")
        logger.info(f"Timestamps processed: {self.stats['total_timestamps_processed']}")
        logger.info(f"Matches discovered: {self.stats['total_matches_discovered']}")
        logger.info(f"Matches processed: {self.stats['total_matches_processed']}")
        logger.info(f"Markets fetched: {self.stats['total_markets_fetched']}")
        logger.info(f"API calls made: {self.stats['api_calls_made']}")
        logger.info(f"Failed requests: {self.stats['failed_requests']}")
        logger.info(f"Retry count: {self.stats['retry_count']}")
        logger.info(f"Avg response time: {self.stats['avg_response_time']:.3f}s")
        if elapsed_time:
            logger.info(f"Elapsed time: {elapsed_time}")
            if self.stats['total_markets_fetched'] > 0:
                markets_per_second = self.stats['total_markets_fetched'] / elapsed_time.total_seconds()
                logger.info(f"Markets/sec: {markets_per_second:.2f}")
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
    print("VIRTUAL ODDS SCRAPER - PARALLEL EDITION")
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
    
    # Worker configuration
    print("\n" + "=" * 50)
    print("WORKER CONFIGURATION")
    print("=" * 50)
    print("You can configure the number of workers for each level:")
    print("- Timestamp workers: Discover timestamps (light)")
    print("- Match Discovery workers: Find matches in timestamps (light-medium)")
    print("- Market workers: Fetch individual market odds (most intensive)")
    
    # Get CPU count for recommendations
    cpu_count = multiprocessing.cpu_count()
    print(f"\nYour system has {cpu_count} CPU cores.")
    print(f"Recommended: TS=2, MD={min(4, cpu_count)}, Market={min(20, cpu_count*4)}")
    
    timestamp_workers = input("\nTimestamp workers (default 2): ").strip()
    timestamp_workers = int(timestamp_workers) if timestamp_workers else 2
    
    match_discovery_workers = input("Match Discovery workers (default 4): ").strip()
    match_discovery_workers = int(match_discovery_workers) if match_discovery_workers else 4
    
    market_workers = input("Market workers (default 15): ").strip()
    market_workers = int(market_workers) if market_workers else 15
    
    # Batch size for market requests
    batch_size = input("\nMarket batch size (default 5, higher = more parallel): ").strip()
    batch_size = int(batch_size) if batch_size else 5
    
    # Rate limit
    rate_limit = input("API rate limit per second (default 30): ").strip()
    rate_limit = int(rate_limit) if rate_limit else 30
    
    print(f"\nWorker configuration: TS={timestamp_workers}, MD={match_discovery_workers}, Market={market_workers}")
    print(f"Batch size: {batch_size}, Rate limit: {rate_limit}/sec")
    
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
    
    return mode, start_period, cache_file, num_timestamps, timestamp_workers, match_discovery_workers, market_workers, batch_size, rate_limit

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
    logger.info("Starting Virtual Odds Scraper - Parallel Edition")
    logger.info("=" * 50)
    
    # Get user input
    mode, start_period, cache_file, num_timestamps, ts_workers, md_workers, market_workers, batch_size, rate_limit = get_user_input()
    
    # Initialize scraper with worker configuration
    scraper = VirtualOddsScraper(
        cache_ttl=3600,
        timestamp_workers=ts_workers,
        match_discovery_workers=md_workers,
        market_workers=market_workers,
        batch_size=batch_size,
        rate_limit=rate_limit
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