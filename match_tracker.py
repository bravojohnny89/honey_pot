import requests
import time
from datetime import datetime, timedelta
import sys
import os
import json
import csv
from typing import List, Optional, Dict
from collections import defaultdict
import threading

class VirtualMatchesMonitor:
    def __init__(self, competition_id: str = "1"):
        self.base_url = "https://odibets.com/pxy/virtuals"
        self.competition_id = competition_id
        self.timestamps: List[str] = []
        self.current_index = 0
        self.session = requests.Session()
        self.match_duration = 35
        self.live_events = defaultdict(list)
        self.notified_goals = set()
        
        # Create base directory for match data
        self.base_data_dir = "live_match_data"
        self.create_directory(self.base_data_dir)
        
        # Headers to mimic a browser request
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
            'Accept': 'application/json, text/plain, */*',
            'Referer': 'https://odibets.com/',
            'Origin': 'https://odibets.com'
        })

    def create_directory(self, path: str):
        """Create a directory if it doesn't exist"""
        if not os.path.exists(path):
            os.makedirs(path)
            print(f"📁 Created directory: {path}")

    def create_match_folder(self, timestamp: str) -> str:
        """
        Create a folder for a specific match timestamp
        Returns the folder path
        """
        # Format: live_match_data/2026-03-04_15-24-00
        folder_name = timestamp.replace(":", "-").replace(" ", "_")
        folder_path = os.path.join(self.base_data_dir, folder_name)
        self.create_directory(folder_path)
        return folder_path

    def save_match_data_json(self, folder_path: str, match_data: dict, filename: str = "match_data.json"):
        """Save match data as JSON file"""
        file_path = os.path.join(folder_path, filename)
        try:
            with open(file_path, 'w', encoding='utf-8') as f:
                json.dump(match_data, f, indent=2, ensure_ascii=False)
            print(f"  💾 Saved JSON: {filename}")
        except Exception as e:
            print(f"  ❌ Error saving JSON: {e}")

    def save_match_data_csv(self, folder_path: str, matches: List[dict], halftime: List[dict], filename: str = "match_data.csv"):
        """Save match data as CSV file with separate sheets concept"""
        file_path = os.path.join(folder_path, filename)
        
        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as csvfile:
                writer = csv.writer(csvfile)
                
                # Write header for matches section
                writer.writerow(['=== MATCHES ==='])
                writer.writerow(['Match ID', 'Home Team', 'Away Team', 'Home ID', 'Away ID', 
                               'Result', 'Status', 'Start Time', 'End Time', 'Round ID', 'Season ID'])
                
                # Write match data
                for match in matches:
                    writer.writerow([
                        match.get('parent_match_id', ''),
                        match.get('home_team', ''),
                        match.get('away_team', ''),
                        match.get('home_id', ''),
                        match.get('away_id', ''),
                        match.get('result', ''),
                        match.get('status', ''),
                        match.get('start_time', ''),
                        match.get('end_time', ''),
                        match.get('round_id', ''),
                        match.get('season_id', '')
                    ])
                
                # Add blank row
                writer.writerow([])
                
                # Write header for halftime/goals section
                writer.writerow(['=== GOALS & HALFTIME SCORES ==='])
                writer.writerow(['Match ID', 'Half Time Score', 'Goal Timeline', 'Goal Details'])
                
                # Write halftime/goal data
                for ht in halftime:
                    match_id = ht.get('ParentMatchID', '')
                    ht_score = ht.get('HtScore', '')
                    scoring_time = ht.get('ScoringTime', '')
                    
                    # Parse goals for detailed column
                    goals_detailed = []
                    if scoring_time:
                        for event in scoring_time.split(','):
                            event = event.strip()
                            if event:
                                minute = event[:-2] if event.endswith((':h', ':a')) else event
                                team = 'HOME' if event.endswith(':h') else 'AWAY' if event.endswith(':a') else 'UNKNOWN'
                                goals_detailed.append(f"{minute}' ({team})")
                    
                    writer.writerow([
                        match_id,
                        ht_score,
                        scoring_time,
                        '; '.join(goals_detailed)
                    ])
            
            print(f"  💾 Saved CSV: {filename}")
            
        except Exception as e:
            print(f"  ❌ Error saving CSV: {e}")

    def save_match_summary(self, folder_path: str, timestamp: str, matches: List[dict], 
                          halftime: List[dict], filename: str = "match_summary.txt"):
        """Save a human-readable summary of the match"""
        file_path = os.path.join(folder_path, filename)
        
        try:
            with open(file_path, 'w', encoding='utf-8') as f:
                # Header
                f.write("=" * 60 + "\n")
                f.write(f"VIRTUAL MATCH SUMMARY\n")
                f.write(f"Match Time: {timestamp}\n")
                f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
                f.write("=" * 60 + "\n\n")
                
                # Match statistics
                f.write(f"📊 MATCH STATISTICS\n")
                f.write("-" * 40 + "\n")
                f.write(f"Total Matches: {len(matches)}\n")
                
                # Calculate statistics
                total_goals = 0
                home_wins = 0
                away_wins = 0
                draws = 0
                
                for match in matches:
                    result = match.get('result', '0:0')
                    try:
                        h, a = map(int, result.split(':'))
                        total_goals += h + a
                        if h > a:
                            home_wins += 1
                        elif a > h:
                            away_wins += 1
                        else:
                            draws += 1
                    except:
                        pass
                
                f.write(f"Total Goals: {total_goals}\n")
                f.write(f"Average Goals/Match: {total_goals/len(matches):.2f}\n")
                f.write(f"Home Wins: {home_wins}\n")
                f.write(f"Away Wins: {away_wins}\n")
                f.write(f"Draws: {draws}\n\n")
                
                # Match details
                f.write(f"📋 MATCH DETAILS\n")
                f.write("-" * 40 + "\n")
                
                # Create a dictionary for quick halftime lookup
                halftime_dict = {ht.get('ParentMatchID'): ht for ht in halftime}
                
                for i, match in enumerate(matches, 1):
                    match_id = match.get('parent_match_id', '')
                    home = match.get('home_team', 'Unknown')
                    away = match.get('away_team', 'Unknown')
                    result = match.get('result', '0:0')
                    status = match.get('status', 0)
                    
                    status_text = "Finished" if status == 3 else "Live" if status == 1 else "Scheduled"
                    
                    f.write(f"\nMatch #{i}: {home} vs {away}\n")
                    f.write(f"  🏆 Final Score: {result}\n")
                    f.write(f"  📍 Status: {status_text}\n")
                    
                    # Add goal timeline if available
                    if match_id in halftime_dict:
                        ht = halftime_dict[match_id]
                        ht_score = ht.get('HtScore', 'N/A')
                        scoring_time = ht.get('ScoringTime', '')
                        
                        f.write(f"  ⚽ Half Time Score: {ht_score}\n")
                        
                        if scoring_time:
                            f.write(f"  ⏱️  Goal Timeline:\n")
                            for event in scoring_time.split(','):
                                event = event.strip()
                                if event:
                                    minute = event[:-2] if event.endswith((':h', ':a')) else event
                                    team = "HOME" if event.endswith(':h') else "AWAY" if event.endswith(':a') else "Unknown"
                                    f.write(f"     • {minute}' - {team} team\n")
                    
                    f.write("\n" + "-" * 30 + "\n")
                
                # Footer
                f.write("\n" + "=" * 60 + "\n")
                f.write("End of Match Summary\n")
                f.write("=" * 60 + "\n")
            
            print(f"  💾 Saved Summary: {filename}")
            
        except Exception as e:
            print(f"  ❌ Error saving summary: {e}")

    def save_all_match_data(self, timestamp: str, live_data: dict):
        """
        Save all match data in multiple formats
        """
        if not live_data or live_data.get('status_code') != 200:
            print("  ⚠️ No valid data to save")
            return
        
        data = live_data.get('data', {})
        matches = data.get('matches', [])
        halftime = data.get('half_time', [])
        
        if not matches:
            print("  ⚠️ No matches in data")
            return
        
        # Create folder for this match timestamp
        folder_path = self.create_match_folder(timestamp)
        print(f"\n📁 Saving match data to: {folder_path}")
        
        # Save JSON format (full data)
        self.save_match_data_json(folder_path, live_data, "complete_match_data.json")
        
        # Save CSV format (structured tables)
        self.save_match_data_csv(folder_path, matches, halftime, "match_data.csv")
        
        # Save human-readable summary
        self.save_match_summary(folder_path, timestamp, matches, halftime, "match_summary.txt")
        
        # Also save individual match JSON files
        matches_folder = os.path.join(folder_path, "individual_matches")
        self.create_directory(matches_folder)
        
        for i, match in enumerate(matches, 1):
            match_id = match.get('parent_match_id', f'match_{i}')
            match_file = os.path.join(matches_folder, f"match_{match_id}.json")
            
            # Find corresponding halftime data
            match_halftime = next(
                (ht for ht in halftime if ht.get('ParentMatchID') == match_id),
                {}
            )
            
            match_complete = {
                'match': match,
                'halftime': match_halftime,
                'timestamp': timestamp
            }
            
            with open(match_file, 'w', encoding='utf-8') as f:
                json.dump(match_complete, f, indent=2, ensure_ascii=False)
        
        print(f"  💾 Saved {len(matches)} individual match files")
        print(f"✅ All data saved successfully!")

    def clear_screen(self):
        """Clear the terminal screen"""
        os.system('cls' if os.name == 'nt' else 'clear')

    def fetch_live_matches(self, timestamp: str) -> Optional[Dict]:
        """Fetch detailed live match data with tab=live and level=5"""
        try:
            params = {
                'competition_id': self.competition_id,
                'tab': 'live',
                'period': timestamp,
                'level': '5',
                'platform': 'desktop',
                'auto': 'true',
                'view': 'odileague',
                'resource': 'virtuals'
            }
            
            response = self.session.get(self.base_url, params=params, timeout=5)
            response.raise_for_status()
            
            return response.json()
            
        except requests.exceptions.RequestException as e:
            return None

    def fetch_timestamps_from_api(self) -> List[str]:
        """Fetch actual timestamps by checking multiple periods"""
        timestamps = []
        current_time = datetime.now()
        
        print("🔄 Scanning for upcoming matches...")
        for minutes_offset in range(0, 240, 2):
            check_time = current_time + timedelta(minutes=minutes_offset)
            check_time = check_time.replace(second=0, microsecond=0)
            timestamp = check_time.strftime("%Y-%m-%d %H:%M:00")
            
            if self.check_timestamp_exists(timestamp):
                timestamps.append(timestamp)
                print(f"  ✓ Found match at {timestamp[11:16]}")
        
        return timestamps

    def check_timestamp_exists(self, timestamp: str) -> bool:
        """Check if there are matches for a specific timestamp"""
        try:
            params = {
                'competition_id': self.competition_id,
                'tab': '',
                'period': timestamp,
                'level': '3',
                'platform': 'desktop',
                'view': 'odileague',
                'resource': 'virtuals'
            }
            
            response = self.session.get(self.base_url, params=params, timeout=5)
            data = response.json()
            
            if data.get('status_code') == 200:
                matches = data.get('data', {}).get('matches', [])
                return len(matches) > 0
            return False
            
        except:
            return False

    def get_match_status(self, timestamp: str) -> tuple:
        """Get the status of matches for a timestamp"""
        try:
            params = {
                'competition_id': self.competition_id,
                'tab': '',
                'period': timestamp,
                'level': '3',
                'platform': 'desktop',
                'view': 'odileague',
                'resource': 'virtuals'
            }
            
            response = self.session.get(self.base_url, params=params, timeout=5)
            data = response.json()
            
            if data.get('status_code') == 200:
                matches = data.get('data', {}).get('matches', [])
                if matches:
                    all_finished = all(m.get('status') == 3 for m in matches)
                    any_live = any(m.get('status') == 1 for m in matches)
                    
                    first_match = matches[0]
                    start_time = first_match.get('start_time')
                    end_time = first_match.get('end_time')
                    
                    return (any_live, all_finished, start_time, end_time, data)
            
            return (False, False, None, None, None)
            
        except:
            return (False, False, None, None, None)

    def parse_goal_events(self, half_time_data: List[Dict]) -> Dict:
        """Parse goal events from half_time data"""
        goal_events = {}
        
        for ht in half_time_data:
            match_id = ht.get('ParentMatchID')
            scoring_time = ht.get('ScoringTime', '')
            
            if scoring_time:
                goals = []
                for event in scoring_time.split(','):
                    event = event.strip()
                    if event:
                        minute = event[:-2] if event.endswith((':h', ':a')) else event
                        team = 'HOME' if event.endswith(':h') else 'AWAY' if event.endswith(':a') else '?'
                        
                        goals.append({
                            'minute': minute,
                            'team': team,
                            'description': f"⚽ GOAL! {minute}' - {team} team"
                        })
                
                goal_events[match_id] = goals
        
        return goal_events

    def monitor_live_events(self, timestamp: str):
        """
        Monitor live events during a match and save the data
        """
        print(f"\n🔴 Starting live event monitoring for {timestamp[11:16]}")
        print("=" * 60)
        
        # Clear previous notifications
        self.notified_goals.clear()
        
        live_start_time = time.time()
        last_goals_count = defaultdict(int)
        data_saved = False  # Track if we've saved the data
        
        while time.time() - live_start_time < self.match_duration + 5:
            # Fetch detailed live data
            live_data = self.fetch_live_matches(timestamp)
            
            if live_data and live_data.get('status_code') == 200:
                data = live_data.get('data', {})
                matches = data.get('matches', [])
                half_time = data.get('half_time', [])
                
                # Save data when match is finished (status 3 for all matches)
                if not data_saved:
                    all_finished = all(m.get('status') == 3 for m in matches) if matches else False
                    if all_finished or (time.time() - live_start_time > self.match_duration):
                        print("\n💾 Saving match data...")
                        self.save_all_match_data(timestamp, live_data)
                        data_saved = True
                
                # Parse goal events
                goal_events = self.parse_goal_events(half_time)
                
                # Clear screen for live updates
                self.clear_screen()
                
                # Display live match header
                print("=" * 60)
                print("🔴 LIVE MATCH EVENTS".center(60))
                print("=" * 60)
                print(f"🕐 Match Time: {timestamp[11:16]}")
                print(f"⏱️  Elapsed: {int(time.time() - live_start_time)}s / {self.match_duration}s")
                if data_saved:
                    print("💾 Data saved ✓")
                print("-" * 60)
                
                # Display live scores and new events
                for match in matches:
                    match_id = match.get('parent_match_id')
                    home_team = match.get('home_team', 'Unknown')
                    away_team = match.get('away_team', 'Unknown')
                    result = match.get('result', '0:0')
                    status = match.get('status', 0)
                    
                    status_icon = "🔴" if status == 1 else "✅" if status == 3 else "⏳"
                    
                    print(f"\n{status_icon} {home_team} vs {away_team}")
                    print(f"   Score: {result}")
                    
                    if match_id in goal_events:
                        goals = goal_events[match_id]
                        current_goal_count = len(goals)
                        
                        if current_goal_count > last_goals_count[match_id]:
                            new_goals = goals[last_goals_count[match_id]:]
                            for goal in new_goals:
                                if goal['description'] not in self.notified_goals:
                                    print(f"   ➜ {goal['description']}")
                                    self.notified_goals.add(goal['description'])
                            
                            last_goals_count[match_id] = current_goal_count
                        
                        elif current_goal_count <= 3:
                            for goal in goals:
                                print(f"   • {goal['minute']}' ({goal['team']})")
                
                print("\n" + "-" * 60)
                print("🔄 Watching for new events...")
            
            time.sleep(1)
        
        print("\n✅ Match finished!")
        if not data_saved:
            # Final attempt to save data
            final_data = self.fetch_live_matches(timestamp)
            if final_data:
                self.save_all_match_data(timestamp, final_data)
        
        print("🔍 Check the 'live_match_data' folder for saved files")
        time.sleep(3)

    def display_timer(self, current_timestamp: str, next_timestamp: str, 
                     seconds_remaining: float, match_data: dict = None, 
                     is_live: bool = False, is_finished: bool = False):
        """Display timer with option to launch live monitoring"""
        self.clear_screen()
        
        print("=" * 60)
        print("🎮 VIRTUAL MATCHES TIMER & EVENT MONITOR".center(60))
        print("=" * 60)
        print()
        
        current_time = datetime.now().strftime("%H:%M:%S")
        print(f"🕐 Current Time: {current_time}")
        print(f"📁 Data Directory: {self.base_data_dir}/")
        print()
        
        current_time_obj = datetime.strptime(current_timestamp, "%Y-%m-%d %H:%M:00")
        current_time_str = current_time_obj.strftime("%H:%M")
        
        if is_finished:
            print(f"✅ MATCH AT {current_time_str} IS FINISHED")
            print(f"⏱️  Duration: {self.match_duration} seconds")
        elif is_live:
            print(f"🔴 MATCH AT {current_time_str} IS NOW LIVE!")
            print(f"⏱️  Auto-saving to: {self.base_data_dir}/{current_timestamp.replace(':', '-').replace(' ', '_')}/")
            print(f"⚡  Starting live monitoring in 3 seconds...")
            
            # Auto-start live monitoring
            time.sleep(3)
            self.monitor_live_events(current_timestamp)
            self.current_index += 1
        else:
            print(f"⏳ NEXT MATCH: {current_time_str}")
            print()
            print(f"   ⏰ TIME UNTIL MATCH: {self.format_time(seconds_remaining)}")
        
        print()
        
        if next_timestamp and not is_finished:
            next_time_obj = datetime.strptime(next_timestamp, "%Y-%m-%d %H:%M:00")
            next_time_str = next_time_obj.strftime("%H:%M")
            print(f"📅 NEXT MATCH: {next_time_str}")
        
        print()
        print("-" * 60)
        print(f"📊 SESSION: {self.current_index + 1}/{len(self.timestamps)} | "
              f"STATUS: {'LIVE' if is_live else 'FINISHED' if is_finished else 'WAITING'}")
        print("🔄 Auto-refreshing | Data auto-saves on match completion")

    def format_time(self, seconds: float) -> str:
        """Format seconds into MM:SS format"""
        if seconds < 0:
            seconds = 0
        minutes = int(seconds // 60)
        seconds = int(seconds % 60)
        return f"{minutes:02d}:{seconds:02d}"

    def monitor_timestamps(self):
        """Main monitoring loop with automatic live event capture"""
        print("🎮 VIRTUAL MATCHES TIMER & EVENT MONITOR")
        print("=" * 60)
        print("📁 Match data will be saved to: 'live_match_data/' folder")
        print("=" * 60)
        
        # Fetch timestamps
        self.timestamps = self.fetch_timestamps_from_api()
        
        if not self.timestamps:
            print("❌ No upcoming matches found!")
            return
        
        # Find start index
        now = datetime.now()
        for i, ts in enumerate(self.timestamps):
            target_time = datetime.strptime(ts, "%Y-%m-%d %H:%M:00")
            if target_time >= now - timedelta(seconds=30):
                self.current_index = i
                break
        
        print(f"\n✅ Found {len(self.timestamps)} match sessions")
        print(f"🎯 Starting with match at {self.timestamps[self.current_index][11:16]}")
        print("💡 Live matches will be automatically saved to organized folders")
        time.sleep(3)
        
        try:
            while self.current_index < len(self.timestamps):
                current_timestamp = self.timestamps[self.current_index]
                next_timestamp = (self.timestamps[self.current_index + 1] 
                                if self.current_index + 1 < len(self.timestamps) 
                                else None)
                
                while True:
                    # Get current match status
                    is_live, is_finished, start_time, end_time, match_data = self.get_match_status(current_timestamp)
                    
                    if is_finished:
                        self.display_timer(current_timestamp, next_timestamp, 0, match_data, False, True)
                        time.sleep(2)
                        self.current_index += 1
                        break
                    
                    elif is_live:
                        self.display_timer(current_timestamp, next_timestamp, 0, match_data, True, False)
                        # The display_timer function now auto-starts live monitoring
                        break
                    
                    else:
                        seconds_remaining = self.calculate_time_until_match(current_timestamp)
                        self.display_timer(current_timestamp, next_timestamp, seconds_remaining, None, False, False)
                    
                    time.sleep(1)
                    
        except KeyboardInterrupt:
            print("\n\n👋 Monitoring stopped")
            print(f"📁 Match data saved in: {self.base_data_dir}/")
            sys.exit(0)

    def calculate_time_until_match(self, target_time_str: str) -> float:
        """Calculate seconds until the target match time"""
        target_time = datetime.strptime(target_time_str, "%Y-%m-%d %H:%M:00")
        now = datetime.now()
        return (target_time - now).total_seconds()

def main():
    """Main function to run the virtual matches monitor"""
    monitor = VirtualMatchesMonitor(competition_id="1")
    monitor.monitor_timestamps()

if __name__ == "__main__":
    main()