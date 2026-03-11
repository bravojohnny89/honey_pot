import requests
import json
import csv
import os
from datetime import datetime
import time
import schedule
from pathlib import Path

class OdibetsStandingsScraper:
    def __init__(self, base_url="https://odibets.com/pxy/virtuals"):
        self.base_url = base_url
        self.headers = {
            'accept': 'application/json, text/plain, */*',
            'accept-encoding': 'gzip, deflate, br, zstd',
            'accept-language': 'en-US,en;q=0.9',
            'authorization': 'Bearer',
            'content-type': 'application/json',
            'referer': 'https://odibets.com/odileague',
            'sec-ch-ua': '"Not:A-Brand";v="99", "Google Chrome";v="145", "Chromium";v="145"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-origin',
            'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
            'x-odi-key': 'OTlM5kTO2IzN3EjK1QTMqUWbvJHaDpyc39GZul2VqATdxcWMmNTZ4ATMnp2MuN2aiF3ct9mckTk='
        }
        
    def get_current_standings(self):
        """Fetch current standings from the API"""
        # Fix the datetime formatting - use %S for seconds instead of %00
        current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        params = {
            'competition_id': '1',
            'tab': 'standings',
            'period': current_time,
            'level': '2',
            'platform': 'desktop',
            'view': 'odileague',
            'ua': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
            'resource': 'virtuals'
        }
        
        try:
            print(f"Fetching data for period: {current_time}")
            response = requests.get(self.base_url, headers=self.headers, params=params, timeout=10)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.Timeout:
            print("Error: Request timed out")
            return None
        except requests.exceptions.RequestException as e:
            print(f"Error fetching data: {e}")
            return None
        except json.JSONDecodeError as e:
            print(f"Error parsing JSON response: {e}")
            return None
    
    def parse_standings(self, data):
        """Extract standings data from API response"""
        if data and 'data' in data and 'standings' in data['data']:
            return data['data']['standings']
        print("No standings data found in response")
        return []
    
    def save_to_csv(self, standings, filepath):
        """Save standings to CSV file"""
        if not standings:
            print("No standings to save to CSV")
            return False
        
        # Define CSV columns
        fieldnames = ['position', 'team_id', 'team_name', 'team_form', 'points', 'competition_id', 'season']
        
        try:
            with open(filepath, 'w', newline='', encoding='utf-8') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
                writer.writeheader()
                
                # Add position number to each team
                for idx, team in enumerate(standings, start=1):
                    team_data = {
                        'position': idx,
                        'team_id': team.get('team_id', ''),
                        'team_name': team.get('team_name', ''),
                        'team_form': team.get('team_form', ''),
                        'points': team.get('points', ''),
                        'competition_id': team.get('competition_id', ''),
                        'season': team.get('season', '')
                    }
                    writer.writerow(team_data)
            print(f"✓ CSV saved with {len(standings)} teams")
            return True
        except Exception as e:
            print(f"Error saving CSV: {e}")
            return False
    
    def save_to_json(self, data, filepath):
        """Save complete data to JSON file"""
        try:
            with open(filepath, 'w', encoding='utf-8') as jsonfile:
                json.dump(data, jsonfile, indent=2, ensure_ascii=False)
            print(f"✓ JSON saved")
            return True
        except Exception as e:
            print(f"Error saving JSON: {e}")
            return False
    
    def create_session_folder(self):
        """Create a new session folder with timestamp"""
        # Create main standings folder if it doesn't exist
        main_folder = Path("standings")
        main_folder.mkdir(exist_ok=True)
        
        # Create session folder with timestamp
        session_id = datetime.now().strftime('%Y%m%d_%H%M%S')
        session_folder = main_folder / session_id
        session_folder.mkdir(exist_ok=True)
        
        return session_folder, session_id
    
    def scrape_and_save(self):
        """Main function to scrape and save standings"""
        print(f"\n{'='*50}")
        print(f"Starting scrape at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'='*50}")
        
        # Fetch current standings
        data = self.get_current_standings()
        
        if data:
            standings = self.parse_standings(data)
            
            if standings:
                # Create session folder
                session_folder, session_id = self.create_session_folder()
                
                # Save files
                json_file = session_folder / f"standings_{session_id}.json"
                csv_file = session_folder / f"standings_{session_id}.csv"
                
                # Save JSON (full response)
                if self.save_to_json(data, json_file):
                    print(f"  Location: {json_file}")
                
                # Save CSV (standings only)
                if self.save_to_csv(standings, csv_file):
                    print(f"  Location: {csv_file}")
                
                # Display current top 5
                print(f"\nCurrent Top 5 - Session: {session_id}")
                print("-" * 40)
                for idx, team in enumerate(standings[:5], start=1):
                    print(f"{idx}. {team['team_name']} - {team['points']} pts ({team['team_form']})")
                
                # Save metadata
                metadata = {
                    'session_id': session_id,
                    'scrape_time': datetime.now().isoformat(),
                    'total_teams': len(standings),
                    'competition_id': data['data'].get('meta', {}).get('competition_id'),
                    'season_id': data['data'].get('meta', {}).get('season_id'),
                    'period': data['data'].get('meta', {}).get('period')
                }
                
                metadata_file = session_folder / f"metadata_{session_id}.json"
                with open(metadata_file, 'w', encoding='utf-8') as f:
                    json.dump(metadata, f, indent=2)
                
                print(f"\n✓ All files saved in: {session_folder}")
                print(f"{'='*50}\n")
            else:
                print("✗ No standings data found in response")
        else:
            print("✗ Failed to fetch data")
    
    def run_continuous(self, interval_minutes=2):
        """Run the scraper continuously at specified intervals"""
        print(f"Starting continuous scraping every {interval_minutes} minutes")
        print("Press Ctrl+C to stop\n")
        
        # Run immediately
        self.scrape_and_save()
        
        # Schedule subsequent runs
        schedule.every(interval_minutes).minutes.do(self.scrape_and_save)
        
        try:
            while True:
                schedule.run_pending()
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n\nScraping stopped by user")
            print(f"Total runs completed")

def main():
    # Initialize scraper
    scraper = OdibetsStandingsScraper()
    
    # Run continuously every 2 minutes
    scraper.run_continuous(interval_minutes=2)

if __name__ == "__main__":
    main()