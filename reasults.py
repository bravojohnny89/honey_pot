import requests
import json
import time
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple, Set
import os
from pathlib import Path
import sys
import hashlib
import select

class VirtualResultsScraper:
    """
    A scraper for Odibets virtual football results with organized storage structure
    """
    
    def __init__(self, base_dir: str = "scraped_data"):
        """
        Initialize the scraper with organized directory structure
        
        Args:
            base_dir: Base directory for all scraped data
        """
        self.base_dir = Path(base_dir)
        self.base_url = "https://odibets.com/pxy/virtuals"
        self.setup_directory_structure()
        
        # Headers from the original request
        self.headers = {
            'authority': 'odibets.com',
            'accept': 'application/json, text/plain, */*',
            'accept-encoding': 'gzip, deflate, br, zstd',
            'accept-language': 'en-US,en;q=0.9',
            'authorization': 'Bearer',
            'cache-control': 'no-cache',
            'content-type': 'application/json',
            'pragma': 'no-cache',
            'priority': 'u=1, i',
            'referer': 'https://odibets.com/odileague',
            'sec-ch-ua': '"Not:A-Brand";v="99", "Google Chrome";v="145", "Chromium";v="145"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-origin',
            'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
            'x-odi-key': 'OTlMzIjM2IzN3EjK1QTMqUWbvJHaDpyc39GZul2VqATdxcWMmNTZ4ATMnp2MuN2aiF3ct9mckTE='
        }
        
        # Base query parameters (without period)
        self.base_params = {
            'competition_id': '1',
            'tab': 'results',
            'level': '2',
            'platform': 'desktop',
            'view': 'odileague',
            'resource': 'virtuals',
            'ua': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36'
        }
        
        # Session tracking
        self.session_id = None
        self.session_start_time = None
        self.session_end_time = None
        self.current_mode = None
        self.session_dir = None
        self.session_summary_dir = None
        self.logger = None
        
        # Enhanced tracking for seen data
        self.tracking_file = self.base_dir / 'tracking' / 'seen_data.json'
        self.seen_data = self.load_seen_data()
        
        # Scraping state
        self.scraping_active = False
        
        # Fix Windows console encoding
        if sys.platform == 'win32':
            import codecs
            sys.stdout = codecs.getwriter('utf-8')(sys.stdout.buffer, 'strict')
            sys.stderr = codecs.getwriter('utf-8')(sys.stderr.buffer, 'strict')
        
    def setup_directory_structure(self):
        """Create the organized directory structure"""
        # Base directories
        self.base_dir.mkdir(exist_ok=True)
        
        # Results directory with mode subdirectories
        self.results_dir = self.base_dir / 'results'
        self.results_dir.mkdir(exist_ok=True)
        
        self.test_results_dir = self.results_dir / 'test_mode'
        self.test_results_dir.mkdir(exist_ok=True)
        
        self.main_results_dir = self.results_dir / 'main_mode'
        self.main_results_dir.mkdir(exist_ok=True)
        
        # Summaries directory with session subdirectories
        self.summaries_dir = self.base_dir / 'summaries'
        self.summaries_dir.mkdir(exist_ok=True)
        
        # Tracking directory for persistent data
        self.tracking_dir = self.base_dir / 'tracking'
        self.tracking_dir.mkdir(exist_ok=True)
        
        # Logs directory
        self.logs_dir = self.base_dir / 'logs'
        self.logs_dir.mkdir(exist_ok=True)
        
        print(f"Directory structure created under: {self.base_dir}")

    def load_seen_data(self) -> Dict:
        """
        Load comprehensive tracking data including:
        - seen_match_ids: Set of unique match IDs
        - seen_rounds: Set of round identifiers (season_id + round_id)
        - seen_timestamps: Latest timestamp seen for each period
        - match_fingerprints: Hash of match data to detect changes
        """
        if self.tracking_file.exists():
            try:
                with open(self.tracking_file, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    # Convert lists back to sets for efficient lookup
                    return {
                        'seen_match_ids': set(data.get('seen_match_ids', [])),
                        'seen_rounds': set(data.get('seen_rounds', [])),
                        'seen_timestamps': data.get('seen_timestamps', {}),
                        'match_fingerprints': data.get('match_fingerprints', {}),
                        'last_period_checked': data.get('last_period_checked'),
                        'total_matches_seen': data.get('total_matches_seen', 0)
                    }
            except Exception as e:
                print(f"Error loading tracking data: {e}")
                return self.get_empty_tracking_data()
        return self.get_empty_tracking_data()
    
    def get_empty_tracking_data(self) -> Dict:
        """Return empty tracking data structure"""
        return {
            'seen_match_ids': set(),
            'seen_rounds': set(),
            'seen_timestamps': {},
            'match_fingerprints': {},
            'last_period_checked': None,
            'total_matches_seen': 0
        }
    
    def save_seen_data(self):
        """Save comprehensive tracking data"""
        try:
            # Convert sets to lists for JSON serialization
            serializable_data = {
                'seen_match_ids': list(self.seen_data['seen_match_ids']),
                'seen_rounds': list(self.seen_data['seen_rounds']),
                'seen_timestamps': self.seen_data['seen_timestamps'],
                'match_fingerprints': self.seen_data['match_fingerprints'],
                'last_period_checked': self.seen_data['last_period_checked'],
                'total_matches_seen': len(self.seen_data['seen_match_ids'])
            }
            
            with open(self.tracking_file, 'w', encoding='utf-8') as f:
                json.dump(serializable_data, f, indent=2)
        except Exception as e:
            if self.logger:
                self.logger.error(f"Error saving tracking data: {e}")
    
    def create_match_fingerprint(self, match: Dict, round_data: Dict) -> str:
        """
        Create a unique fingerprint for a match to detect changes
        Combines match ID, result, and timestamp to ensure we catch updates
        """
        fingerprint_data = f"{match.get('parent_match_id')}_{match.get('result')}_{round_data.get('start_time')}"
        return hashlib.md5(fingerprint_data.encode()).hexdigest()
    
    def extract_new_results_enhanced(self, data: Dict) -> Tuple[List[Dict], Dict]:
        """
        Enhanced method to extract new results with better tracking
        
        Returns:
            Tuple of (new_matches, stats)
        """
        new_matches = []
        stats = {
            'total_rounds': 0,
            'total_matches': 0,
            'new_matches': 0,
            'updated_matches': 0,
            'skipped_duplicates': 0,
            'periods_covered': []  # Changed from set() to list for JSON serialization
        }
        
        if not data or 'data' not in data or 'results' not in data['data']:
            return new_matches, stats
        
        results = data['data']['results']
        stats['total_rounds'] = len(results)
        
        # Use a temporary set for deduplication
        periods_set = set()
        
        for round_data in results:
            round_time = round_data.get('start_time', '')
            round_id = round_data.get('round_id', '')
            season_id = round_data.get('season_id', '')
            
            # Create unique round identifier
            round_key = f"{season_id}_{round_id}"
            
            # Track periods covered (using set for dedup, then convert to list)
            if round_time:
                periods_set.add(round_time)
            
            if 'matches' in round_data:
                for match in round_data['matches']:
                    stats['total_matches'] += 1
                    match_id = match.get('parent_match_id')
                    
                    if not match_id:
                        continue
                    
                    # Create fingerprint for this match data
                    current_fingerprint = self.create_match_fingerprint(match, round_data)
                    
                    # Check if we've seen this match before
                    if match_id in self.seen_data['seen_match_ids']:
                        # Check if the match data has changed (score update)
                        old_fingerprint = self.seen_data['match_fingerprints'].get(match_id)
                        if old_fingerprint != current_fingerprint:
                            # Match has been updated (score changed)
                            stats['updated_matches'] += 1
                            
                            # Add round context to the match
                            enriched_match = {
                                **match,
                                'round_id': round_id,
                                'round_start_time': round_time,
                                'season_id': season_id,
                                'scraped_at': datetime.now().isoformat(),
                                'session_id': self.session_id,
                                'update_type': 'score_updated',
                                'previous_fingerprint': old_fingerprint
                            }
                            new_matches.append(enriched_match)
                            
                            # Update fingerprint
                            self.seen_data['match_fingerprints'][match_id] = current_fingerprint
                            if self.logger:
                                self.logger.info(f"Match updated: {match['home_team']} vs {match['away_team']} - New score: {match['result']}")
                        else:
                            stats['skipped_duplicates'] += 1
                    else:
                        # New match never seen before
                        stats['new_matches'] += 1
                        
                        # Add round context to the match
                        enriched_match = {
                            **match,
                            'round_id': round_id,
                            'round_start_time': round_time,
                            'season_id': season_id,
                            'scraped_at': datetime.now().isoformat(),
                            'session_id': self.session_id,
                            'update_type': 'new_match'
                        }
                        new_matches.append(enriched_match)
                        
                        # Add to tracking
                        self.seen_data['seen_match_ids'].add(match_id)
                        self.seen_data['match_fingerprints'][match_id] = current_fingerprint
                        self.seen_data['seen_rounds'].add(round_key)
                        
                        if self.logger:
                            self.logger.debug(f"New match found: {match['home_team']} vs {match['away_team']} - {match['result']}")
        
        # Convert set to list for JSON serialization
        stats['periods_covered'] = list(periods_set)
        
        # Update last period checked
        if results and results[0].get('start_time'):
            self.seen_data['last_period_checked'] = results[0]['start_time']
        
        if new_matches:
            if self.logger:
                self.logger.info(f"Found {stats['new_matches']} new and {stats['updated_matches']} updated matches")
            self.save_seen_data()
        
        return new_matches, stats
    
    def get_next_period_to_check(self) -> Optional[str]:
        """
        Determine the next period to check based on previous checks
        This helps in getting new data systematically
        """
        if self.seen_data['last_period_checked']:
            # Parse the last checked time
            try:
                last_time = datetime.strptime(self.seen_data['last_period_checked'], '%Y-%m-%d %H:%M:%S')
                # Add a small increment to get newer data
                next_time = last_time + timedelta(seconds=2)  # Virtual matches are very fast
                return next_time.strftime('%Y-%m-%d %H:%M:%S')
            except:
                pass
        return None

    def start_session(self, mode: str):
        """Start a new scraping session"""
        self.current_mode = mode
        self.session_start_time = datetime.now()
        self.session_id = self.session_start_time.strftime('%Y%m%d_%H%M%S')
        
        # Create session-specific directories
        if mode == 'test':
            self.session_dir = self.test_results_dir / f"session_{self.session_id}"
        else:
            self.session_dir = self.main_results_dir / f"session_{self.session_id}"
        
        self.session_dir.mkdir(exist_ok=True)
        
        # Create session summary directory
        self.session_summary_dir = self.summaries_dir / f"session_{self.session_id}"
        self.session_summary_dir.mkdir(exist_ok=True)
        
        # Setup session-specific logging
        self.setup_session_logging()
        
        # Use ASCII indicators instead of emojis
        self.logger.info(f"[START] Session {self.session_id} started in {mode.upper()} mode")
        self.logger.info(f"[STATS] Total matches seen so far: {len(self.seen_data['seen_match_ids'])}")
        return self.session_id

    def setup_session_logging(self):
        """Setup logging for the current session"""
        # Create session log file
        log_file = self.logs_dir / f"session_{self.session_id}.log"
        
        # Configure logging with UTF-8 encoding for the file handler
        file_handler = logging.FileHandler(log_file, encoding='utf-8')
        file_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
        
        # Console handler with ASCII-only output to avoid Unicode errors
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
        
        # Configure logging
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[file_handler, console_handler],
            force=True
        )
        self.logger = logging.getLogger(__name__)

    def end_session(self):
        """End the current session and create summary"""
        self.session_end_time = datetime.now()
        
        if self.session_id:
            # Calculate session duration
            duration = self.session_end_time - self.session_start_time
            
            # Create session summary
            summary = self.create_session_summary(duration)
            
            # Save summary to file
            summary_file = self.session_summary_dir / f"summary_{self.session_id}.txt"
            with open(summary_file, 'w', encoding='utf-8') as f:
                f.write(summary)
            
            # Also save as JSON for machine readability
            json_summary_file = self.session_summary_dir / f"summary_{self.session_id}.json"
            with open(json_summary_file, 'w', encoding='utf-8') as f:
                json.dump({
                    'session_id': self.session_id,
                    'mode': self.current_mode,
                    'start_time': self.session_start_time.isoformat(),
                    'end_time': self.session_end_time.isoformat(),
                    'duration_seconds': duration.total_seconds(),
                    'total_matches_scraped': len(list(self.session_dir.glob('*.json'))),
                    'total_new_matches': self.calculate_total_new_matches(),
                    'total_unique_matches': len(self.seen_data['seen_match_ids'])
                }, f, indent=2)
            
            self.logger.info(f"[SAVE] Session summary saved to: {summary_file}")
            self.logger.info(f"[END] Session {self.session_id} ended. Duration: {duration}")

    def calculate_total_new_matches(self) -> int:
        """Calculate total new matches found in this session"""
        total = 0
        for result_file in self.session_dir.glob('*.json'):
            try:
                with open(result_file, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    total += data.get('total_matches', 0)
            except:
                pass
        return total

    def create_session_summary(self, duration: timedelta) -> str:
        """Create a detailed text summary of the session"""
        summary = []
        summary.append("="*80)
        summary.append("ODIBETS VIRTUAL RESULTS SCRAPER - SESSION SUMMARY")
        summary.append("="*80)
        summary.append(f"\nSession ID: {self.session_id}")
        summary.append(f"Mode: {self.current_mode.upper()}")
        summary.append(f"Start Time: {self.session_start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        summary.append(f"End Time: {self.session_end_time.strftime('%Y-%m-%d %H:%M:%S')}")
        summary.append(f"Duration: {duration}")
        summary.append(f"\n{'='*80}")
        summary.append("SCRAPING STATISTICS")
        summary.append(f"{'='*80}")
        
        # Count result files
        result_files = list(self.session_dir.glob('*.json'))
        summary.append(f"\nTotal Result Files: {len(result_files)}")
        
        total_matches = self.calculate_total_new_matches()
        summary.append(f"Total New Matches Found This Session: {total_matches}")
        summary.append(f"Total Unique Matches Overall: {len(self.seen_data['seen_match_ids'])}")
        summary.append(f"Total Unique Rounds Seen: {len(self.seen_data['seen_rounds'])}")
        summary.append(f"Last Period Checked: {self.seen_data.get('last_period_checked', 'N/A')}")
        
        # List all result files with details
        if result_files:
            summary.append(f"\n{'='*80}")
            summary.append("RESULT FILES GENERATED")
            summary.append(f"{'='*80}")
            
            for i, file in enumerate(sorted(result_files), 1):
                try:
                    with open(file, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                    summary.append(f"\n{i}. {file.name}")
                    summary.append(f"   - Timestamp: {data.get('scrape_timestamp', 'Unknown')}")
                    summary.append(f"   - Matches: {data.get('total_matches', 0)}")
                    
                    # Show stats if available
                    if 'stats' in data:
                        stats = data['stats']
                        summary.append(f"   - New: {stats.get('new_matches', 0)}, Updated: {stats.get('updated_matches', 0)}")
                    
                    # Show first 3 matches as sample
                    matches = data.get('matches', [])
                    if matches:
                        summary.append(f"   - Sample matches:")
                        for j, match in enumerate(matches[:3]):
                            update_type = match.get('update_type', '')
                            type_indicator = "[NEW]" if update_type == 'new_match' else "[UPD]" if update_type == 'score_updated' else ""
                            summary.append(f"     * {type_indicator} {match.get('home_team', '?')} vs {match.get('away_team', '?')}: {match.get('result', '?')}")
                except Exception as e:
                    summary.append(f"\n{i}. {file.name} - Error reading file: {e}")
        
        # API Performance
        summary.append(f"\n{'='*80}")
        summary.append("SESSION NOTES")
        summary.append(f"{'='*80}")
        summary.append(f"\n- All result files are stored in: {self.session_dir}")
        summary.append(f"- This summary is stored in: {self.session_summary_dir}")
        summary.append(f"- Full session logs: {self.logs_dir}/session_{self.session_id}.log")
        summary.append(f"- Tracking data: {self.tracking_file}")
        
        return "\n".join(summary)

    def make_api_call(self, period_time: Optional[datetime] = None) -> Optional[Dict]:
        """
        Make the API call to fetch virtual results
        
        Args:
            period_time: Specific time for the period parameter (default: current time)
        
        Returns:
            JSON response as dictionary or None if failed
        """
        params = self.base_params.copy()
        
        # Format period parameter
        if period_time:
            period_str = period_time.strftime('%Y-%m-%d %H:%M:%S')
        else:
            # Use next period to check if available
            next_period = self.get_next_period_to_check()
            if next_period:
                period_str = next_period
            else:
                period_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        params['period'] = period_str
        
        try:
            if self.logger:
                self.logger.info(f"Making API call with period: {period_str}")
            response = requests.get(
                self.base_url,
                headers=self.headers,
                params=params,
                timeout=30
            )
            
            if response.status_code == 200:
                if self.logger:
                    self.logger.info("API call successful")
                return response.json()
            else:
                if self.logger:
                    self.logger.error(f"API call failed with status code: {response.status_code}")
                return None
                
        except requests.exceptions.RequestException as e:
            if self.logger:
                self.logger.error(f"Request exception: {e}")
            return None
        except json.JSONDecodeError as e:
            if self.logger:
                self.logger.error(f"JSON decode error: {e}")
            return None
    
    def save_results(self, matches: List[Dict], cycle_info: str = "", stats: Dict = None):
        """
        Save scraped results to a JSON file in the session directory
        
        Args:
            matches: List of match results to save
            cycle_info: Additional info for filename (e.g., cycle number)
            stats: Statistics about this scrape
        """
        if not matches:
            if self.logger:
                self.logger.info("No matches to save")
            return
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        if cycle_info:
            filename = f"results_{cycle_info}_{timestamp}.json"
        else:
            filename = f"results_{timestamp}.json"
        
        filepath = self.session_dir / filename
        
        # Prepare data with metadata - ensure stats doesn't contain any non-serializable objects
        safe_stats = {}
        if stats:
            for key, value in stats.items():
                if isinstance(value, set):
                    safe_stats[key] = list(value)
                else:
                    safe_stats[key] = value
        
        output_data = {
            'session_id': self.session_id,
            'scrape_timestamp': datetime.now().isoformat(),
            'cycle_info': cycle_info,
            'total_matches': len(matches),
            'stats': safe_stats,
            'matches': matches
        }
        
        try:
            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(output_data, f, indent=2)
            if self.logger:
                self.logger.info(f"Saved {len(matches)} matches to {filepath}")
        except Exception as e:
            if self.logger:
                self.logger.error(f"Error saving results: {e}")
    
    def clear_screen(self):
        """Clear the terminal screen"""
        os.system('cls' if os.name == 'nt' else 'clear')
    
    def print_header(self, title):
        """Print a formatted header"""
        print("\n" + "="*60)
        print(f" {title:^58}")
        print("="*60)
    
    def print_menu(self):
        """Display the interactive menu"""
        self.clear_screen()
        self.print_header("ODIBETS VIRTUAL RESULTS SCRAPER")
        print("\n  MAIN MENU")
        print("  " + "-"*30)
        print("  1. [TEST] Testing Mode - Single API Call")
        print("  2. [MAIN] Main Mode - Continuous Scraping (every 10 min)")
        print("  3. [STATS] View Statistics")
        print("  4. [BROWSE] Browse Data Structure")
        print("  5. [SETTINGS] Settings")
        print("  6. [EXIT] Exit")
        print("\n  " + "-"*30)
    
    def testing_mode(self):
        """
        Testing mode: Make a single API call and save results
        """
        # Start session
        self.start_session('test')
        
        self.clear_screen()
        self.print_header("TESTING MODE - Single API Call")
        
        print(f"\n  Session ID: {self.session_id}")
        print(f"  Start Time: {self.session_start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"  Results will be saved to: {self.session_dir}")
        print("\n  Making API call...")
        
        # Make API call
        data = self.make_api_call()
        
        if data:
            # Use enhanced extraction
            new_matches, stats = self.extract_new_results_enhanced(data)
            
            self.save_results(new_matches, "test", stats)
            self.save_seen_data()
            
            # Print summary
            print(f"\n  {'='*50}")
            print(f"  TEST RESULTS SUMMARY")
            print(f"  {'='*50}")
            print(f"  Total rounds scraped: {stats['total_rounds']}")
            print(f"  Total matches processed: {stats['total_matches']}")
            print(f"  New matches found: {stats['new_matches']}")
            print(f"  Updated matches: {stats['updated_matches']}")
            print(f"  Duplicates skipped: {stats['skipped_duplicates']}")
            print(f"  Periods covered: {len(stats['periods_covered'])}")
            print(f"  Data saved to: {self.session_dir}")
            
            # Show sample of new matches
            if new_matches:
                print(f"\n  Sample new matches (first 5):")
                for i, match in enumerate(new_matches[:5]):
                    update_indicator = "[NEW]" if match.get('update_type') == 'new_match' else "[UPD]"
                    print(f"    {i+1}. {update_indicator} {match['home_team']} vs {match['away_team']}: {match['result']}")
        else:
            print("\n  [ERROR] Testing mode failed - no data received")
        
        # End session
        self.end_session()
        input("\n  Press Enter to return to main menu...")
    
    def main_mode(self):
        """
        Main mode: Continuously scrape new results every 10 minutes
        Uses enhanced tracking to identify new and updated matches
        """
        # Start session
        self.start_session('main')
        
        self.clear_screen()
        self.print_header("MAIN MODE - Continuous Scraping")
        
        print(f"\n  Session ID: {self.session_id}")
        print(f"  Start Time: {self.session_start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"  Total matches tracked so far: {len(self.seen_data['seen_match_ids'])}")
        print(f"  Last period checked: {self.seen_data.get('last_period_checked', 'Never')}")
        print(f"  Results will be saved to: {self.session_dir}")
        print("\n  [IMPORTANT] To stop scraping, type 'q' and press Enter")
        print("  The scraper will check for your input after each cycle\n")
        
        cycle_count = 0
        self.scraping_active = True
        
        # Store cumulative stats for this session
        session_stats = {
            'total_new': 0,
            'total_updated': 0,
            'total_cycles': 0
        }
        
        try:
            while self.scraping_active:
                cycle_count += 1
                session_stats['total_cycles'] += 1
                
                print(f"\n  {'='*50}")
                print(f"  Scraping Cycle #{cycle_count} - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                print(f"  {'='*50}")
                
                # Make API call with intelligent period selection
                data = self.make_api_call()
                
                if data:
                    # Use enhanced extraction
                    new_matches, stats = self.extract_new_results_enhanced(data)
                    
                    session_stats['total_new'] += stats['new_matches']
                    session_stats['total_updated'] += stats['updated_matches']
                    
                    if new_matches:
                        # Save new matches
                        self.save_results(new_matches, f"cycle{cycle_count}", stats)
                        
                        # Print detailed summary
                        print(f"\n  Cycle {cycle_count} Summary:")
                        print(f"    [DATA] Total matches processed: {stats['total_matches']}")
                        print(f"    [NEW] New matches found: {stats['new_matches']}")
                        print(f"    [UPD] Updated matches: {stats['updated_matches']}")
                        print(f"    [SKIP] Duplicates skipped: {stats['skipped_duplicates']}")
                        print(f"    [TIME] Periods covered: {len(stats['periods_covered'])}")
                        print(f"    [TOTAL] Total unique matches overall: {len(self.seen_data['seen_match_ids'])}")
                        
                        # Show new matches with indicators
                        if new_matches:
                            print(f"\n    Latest matches:")
                            for match in new_matches[-5:]:  # Show last 5 new matches
                                indicator = "[NEW]" if match.get('update_type') == 'new_match' else "[UPD]"
                                print(f"      {indicator} {match['home_team']} vs {match['away_team']}: {match['result']}")
                    else:
                        print(f"\n  No new or updated matches found in cycle #{cycle_count}")
                        print(f"    [DATA] Total matches processed: {stats['total_matches']}")
                        print(f"    [SKIP] Duplicates skipped: {stats['skipped_duplicates']}")
                
                if not self.scraping_active:
                    break
                
                # Wait for 10 minutes, checking for quit command periodically
                print(f"\n  [WAIT] Waiting 10 minutes until next scrape...")
                print(f"  Session stats so far: {session_stats['total_new']} new, {session_stats['total_updated']} updated")
                print("  Type 'q' and press Enter to stop at any time")
                
                # Wait in smaller increments to check for quit command
                for minute in range(10):
                    if not self.scraping_active:
                        break
                    
                    # Show time remaining every minute
                    if minute > 0:
                        print(f"    {10-minute} minutes remaining...")
                    
                    # Wait for 60 seconds, checking for input
                    for second in range(60):
                        if not self.scraping_active:
                            break
                        time.sleep(1)
                        
                        # Check for quit command (simple input check)
                        if sys.stdin in select.select([sys.stdin], [], [], 0)[0]:
                            user_input = sys.stdin.readline().strip().lower()
                            if user_input == 'q':
                                self.scraping_active = False
                                print("\n  [STOP] Stopping scraper...")
                                break
                
        except KeyboardInterrupt:
            print("\n\n  Scraping interrupted by user.")
        finally:
            self.save_seen_data()
            self.end_session()
            
            # Print session summary
            print(f"\n  {'='*50}")
            print(f"  SESSION FINAL STATISTICS")
            print(f"  {'='*50}")
            print(f"  Total cycles: {session_stats['total_cycles']}")
            print(f"  Total new matches: {session_stats['total_new']}")
            print(f"  Total updated matches: {session_stats['total_updated']}")
            print(f"  Final unique matches count: {len(self.seen_data['seen_match_ids'])}")
            print(f"  Data saved in: {self.session_dir}")
            print(f"  Summary saved in: {self.session_summary_dir}")
            
            input("\n  Press Enter to return to main menu...")
    
    def browse_data_structure(self):
        """Browse the created data structure"""
        self.clear_screen()
        self.print_header("DATA STRUCTURE BROWSER")
        
        print(f"\n  Base Directory: {self.base_dir}")
        print("\n  Directory Tree:")
        print("  " + "-"*40)
        
        def print_tree(path, prefix=""):
            if path.is_dir():
                items = sorted(path.iterdir())
                for i, item in enumerate(items):
                    is_last = i == len(items) - 1
                    if item.is_dir():
                        print(f"  {prefix}{'└── ' if is_last else '├── '}[DIR] {item.name}/")
                        print_tree(item, prefix + ("    " if is_last else "│   "))
                    else:
                        print(f"  {prefix}{'└── ' if is_last else '├── '}[FILE] {item.name}")
        
        print_tree(self.base_dir)
        
        # Show statistics
        print(f"\n  Quick Stats:")
        print(f"     Test mode sessions: {len(list(self.test_results_dir.glob('session_*')))}")
        print(f"     Main mode sessions: {len(list(self.main_results_dir.glob('session_*')))}")
        print(f"     Summary files: {len(list(self.summaries_dir.glob('session_*/summary_*.txt')))}")
        print(f"     Total unique matches: {len(self.seen_data['seen_match_ids'])}")
        
        input("\n\n  Press Enter to return to main menu...")
    
    def print_stats(self):
        """Display scraping statistics"""
        self.clear_screen()
        self.print_header("SCRAPING STATISTICS")
        
        print(f"\n  Base Directory: {self.base_dir}")
        print(f"  Total Unique Matches Seen: {len(self.seen_data['seen_match_ids'])}")
        print(f"  Total Unique Rounds Seen: {len(self.seen_data['seen_rounds'])}")
        print(f"  Last Period Checked: {self.seen_data.get('last_period_checked', 'Never')}")
        
        # Test mode statistics
        test_sessions = list(self.test_results_dir.glob('session_*'))
        print(f"\n  Test Mode:")
        print(f"     Sessions: {len(test_sessions)}")
        if test_sessions:
            total_test_matches = 0
            for session in test_sessions:
                total_test_matches += len(list(session.glob('*.json')))
            print(f"     Result files: {total_test_matches}")
        
        # Main mode statistics
        main_sessions = list(self.main_results_dir.glob('session_*'))
        print(f"\n  Main Mode:")
        print(f"     Sessions: {len(main_sessions)}")
        if main_sessions:
            total_main_files = 0
            for session in main_sessions:
                total_main_files += len(list(session.glob('*.json')))
            print(f"     Result files: {total_main_files}")
        
        # Summaries
        summaries = list(self.summaries_dir.glob('session_*/summary_*.txt'))
        print(f"\n  Summaries: {len(summaries)}")
        
        # Last session info
        all_sessions = sorted(list(self.summaries_dir.glob('session_*')), reverse=True)
        if all_sessions:
            last_session = all_sessions[0].name
            print(f"\n  Last Session: {last_session}")
        
        input("\n\n  Press Enter to return to main menu...")
    
    def print_settings(self):
        """Display and modify settings"""
        self.clear_screen()
        self.print_header("SETTINGS")
        
        print("\n  Current Settings:")
        print("  " + "-"*30)
        print(f"  1. Base Directory: {self.base_dir}")
        print(f"  2. API URL: {self.base_url}")
        print(f"  3. Competition ID: {self.base_params['competition_id']}")
        print(f"  4. Clear all tracking data (reset everything)")
        print(f"  5. View tracking data summary")
        print(f"  6. View last session summary")
        print(f"  7. Back to main menu")
        
        choice = input("\n  Select option (1-7): ").strip()
        
        if choice == '1':
            new_dir = input("  Enter new base directory path: ").strip()
            if new_dir:
                self.base_dir = Path(new_dir)
                self.setup_directory_structure()
                print(f"  [OK] Base directory updated to: {self.base_dir}")
        
        elif choice == '2':
            print("  [WARNING] Changing API URL may break the scraper!")
            new_url = input("  Enter new API URL: ").strip()
            if new_url:
                self.base_url = new_url
                print(f"  [OK] API URL updated to: {self.base_url}")
        
        elif choice == '3':
            new_id = input("  Enter new competition ID: ").strip()
            if new_id:
                self.base_params['competition_id'] = new_id
                print(f"  [OK] Competition ID updated to: {new_id}")
        
        elif choice == '4':
            confirm = input("  [WARNING] Are you sure? This will reset ALL tracking data (y/n): ").strip().lower()
            if confirm == 'y':
                self.seen_data = self.get_empty_tracking_data()
                self.save_seen_data()
                print("  [OK] All tracking data cleared")
        
        elif choice == '5':
            print(f"\n  Tracking Data Summary:")
            print(f"     Total matches tracked: {len(self.seen_data['seen_match_ids'])}")
            print(f"     Total rounds tracked: {len(self.seen_data['seen_rounds'])}")
            print(f"     Last period checked: {self.seen_data.get('last_period_checked', 'Never')}")
            print(f"     Matches with fingerprints: {len(self.seen_data['match_fingerprints'])}")
        
        elif choice == '6':
            self.view_last_summary()
        
        input("\n  Press Enter to continue...")
    
    def view_last_summary(self):
        """View the last session summary"""
        summaries = sorted(list(self.summaries_dir.glob('session_*/summary_*.txt')), reverse=True)
        if summaries:
            last_summary = summaries[0]
            print(f"\n  Last Summary: {last_summary.name}")
            print("  " + "-"*40)
            try:
                with open(last_summary, 'r', encoding='utf-8') as f:
                    content = f.read()
                    # Show first 500 chars or whole file if smaller
                    if len(content) > 500:
                        print(f"\n{content[:500]}...\n\n  (Summary truncated, full version in file)")
                    else:
                        print(f"\n{content}")
            except:
                print("  [ERROR] Error reading summary file")
        else:
            print("\n  No summaries found yet")
    
    def run(self):
        """Main loop to run the interactive menu"""
        while True:
            self.print_menu()
            
            choice = input("  Enter your choice (1-6): ").strip()
            
            if choice == '1':
                self.testing_mode()
            elif choice == '2':
                self.main_mode()
            elif choice == '3':
                self.print_stats()
            elif choice == '4':
                self.browse_data_structure()
            elif choice == '5':
                self.print_settings()
            elif choice == '6':
                self.clear_screen()
                print("\n  Goodbye! Thanks for using the scraper.\n")
                self.save_seen_data()
                sys.exit(0)
            else:
                print("\n  [ERROR] Invalid choice. Please select 1-6.")
                time.sleep(2)

def main():
    """Main function to start the interactive scraper"""
    # Create scraper instance
    scraper = VirtualResultsScraper()
    
    # Run the interactive menu
    scraper.run()

if __name__ == "__main__":
    main()