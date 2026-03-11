#!/usr/bin/env python3
"""
ODIBETS API CUSTOM CALL BUILDER
A simple tool to create and execute custom API calls to Odibets
"""

import requests
import json
from datetime import datetime
import sys

# ============================================
# COLOR CODES FOR BETTER VISIBILITY
# ============================================
class Colors:
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    RED = '\033[91m'
    BOLD = '\033[1m'
    UNDERLINE = '\033[4m'
    END = '\033[0m'

# ============================================
# CONSTANTS (DO NOT CHANGE)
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

# ============================================
# AVAILABLE MARKETS DICTIONARY
# ============================================
MARKETS = {
    "1": {"id": "1X2", "name": "Match Winner (Home, Draw, Away)", "description": "Who will win the match?"},
    "2": {"id": "DC", "name": "Double Chance", "description": "Two chances to win (Home/Draw, Home/Away, Draw/Away)"},
    "3": {"id": "GG", "name": "Both Teams to Score", "description": "Will both teams score? (Yes/No)"},
    "4": {"id": "TG15", "name": "Over/Under 1.5 Goals", "description": "Will there be 2 or more total goals?"},
    "5": {"id": "TG25", "name": "Over/Under 2.5 Goals", "description": "Will there be 3 or more total goals?"},
    "6": {"id": "TG35", "name": "Over/Under 3.5 Goals", "description": "Will there be 4 or more total goals?"},
    "7": {"id": "CS", "name": "Correct Score", "description": "Predict the exact final score"},
    "8": {"id": "HS", "name": "Half-Time Result", "description": "Who is winning at halftime?"},
    "9": {"id": "H1X2", "name": "Half-Time Result", "description": "Alternative half-time betting"},
    "10": {"id": "DR", "name": "Half-Time/Full-Time", "description": "Predict result at both half-time and full-time"},
    "11": {"id": "FTS", "name": "First Team to Score", "description": "Which team scores first?"},
    "12": {"id": "HX1", "name": "Handicap -1", "description": "Home team starts with -1 goal"},
    "13": {"id": "HX2", "name": "Handicap -2", "description": "Home team starts with -2 goals"},
    "14": {"id": "MG", "name": "Multi-Goals", "description": "Total goals ranges (0-1, 2-3, 4-5, 6+)"},
    "15": {"id": "TG", "name": "Total Goals", "description": "Exact number of goals in the match"},
    "16": {"id": "TGOE", "name": "Total Goals Odd/Even", "description": "Will total goals be odd or even?"},
    "17": {"id": "1X2OU15", "name": "1X2 + Over/Under 1.5", "description": "Combine match winner with over/under 1.5"},
    "18": {"id": "1X2OU25", "name": "1X2 + Over/Under 2.5", "description": "Combine match winner with over/under 2.5"},
    "19": {"id": "T1G", "name": "Team 1 Goal/No Goal", "description": "Will the home team score?"},
    "20": {"id": "T2G", "name": "Team 2 Goal/No Goal", "description": "Will the away team score?"},
    "21": {"id": "TFG", "name": "Time of First Goal", "description": "When will the first goal be scored?"}
}

# ============================================
# DISPLAY WELCOME MESSAGE
# ============================================
def display_welcome():
    """Display welcome message and important warnings"""
    print(f"\n{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}     ODIBETS API CUSTOM CALL BUILDER{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    
    print(f"\n{Colors.BOLD}{Colors.RED}⚠️  IMPORTANT WARNINGS:{Colors.END}")
    print(f"{Colors.RED}• You can ONLY select ONE market per API call{Colors.END}")
    print(f"{Colors.RED}• The API will still show the 1X2 market along with your choice{Colors.END}")
    print(f"{Colors.RED}• Make sure your date and time are in the future for upcoming matches{Colors.END}")
    print(f"{Colors.RED}• Times must be in 24-hour format (e.g., 14:30 for 2:30 PM){Colors.END}")
    
    print(f"\n{Colors.BOLD}{Colors.GREEN}📌 WHAT THIS TOOL DOES:{Colors.END}")
    print("• Helps you build a custom API call")
    print("• Makes the actual request to Odibets")
    print("• Displays the formatted results")
    print(f"\n{Colors.YELLOW}Press Enter to continue...{Colors.END}")
    input()

# ============================================
# GET USER INPUTS
# ============================================
def get_user_inputs():
    """Get all necessary information from the user"""
    inputs = {}
    
    print(f"\n{Colors.BOLD}{Colors.BLUE}📝 STEP 1: Choose Your Match Date and Time{Colors.END}")
    print(f"{Colors.YELLOW}(Virtual matches run every 2 minutes, e.g., 14:02, 14:04, 14:06){Colors.END}")
    
    # Get date
    while True:
        try:
            year = input("Enter year (e.g., 2026): ").strip()
            month = input("Enter month (01-12): ").strip()
            day = input("Enter day (01-31): ").strip()
            
            # Validate date
            test_date = f"{year}-{month}-{day}"
            datetime.strptime(test_date, "%Y-%m-%d")
            inputs['date'] = test_date
            break
        except ValueError:
            print(f"{Colors.RED}❌ Invalid date format! Please use numbers only.{Colors.END}")
    
    # Get time
    while True:
        try:
            print(f"\n{Colors.YELLOW}Time in 24-hour format (00-23 for hours, 00-59 for minutes){Colors.END}")
            hour = input("Enter hour (00-23): ").strip()
            minute = input("Enter minute (00-59): ").strip()
            second = "00"  # Always 00 seconds
            
            # Validate time
            test_time = f"{hour}:{minute}:{second}"
            datetime.strptime(test_time, "%H:%M:%S")
            
            inputs['time'] = f"{hour}:{minute}:{second}"
            break
        except ValueError:
            print(f"{Colors.RED}❌ Invalid time format! Please use numbers only.{Colors.END}")
    
    print(f"\n{Colors.BOLD}{Colors.BLUE}📝 STEP 2: Choose Tab Type{Colors.END}")
    print("1. Upcoming matches (for betting odds) - leave empty")
    print("2. Live results (for finished matches)")
    
    while True:
        tab_choice = input("Enter 1 or 2: ").strip()
        if tab_choice == "1":
            inputs['tab'] = ""
            print(f"{Colors.GREEN}✓ Upcoming matches selected{Colors.END}")
            break
        elif tab_choice == "2":
            inputs['tab'] = "live"
            print(f"{Colors.GREEN}✓ Live results selected{Colors.END}")
            break
        else:
            print(f"{Colors.RED}❌ Please enter 1 or 2{Colors.END}")
    
    print(f"\n{Colors.BOLD}{Colors.BLUE}📝 STEP 3: Choose Your Market{Colors.END}")
    print(f"{Colors.RED}{Colors.BOLD}⚠️  REMINDER: You can only select ONE market!{Colors.END}\n")
    
    # Display available markets
    for key, market in MARKETS.items():
        print(f"{Colors.GREEN}{key}.{Colors.END} {market['name']}")
        print(f"   {Colors.YELLOW}→ {market['description']}{Colors.END}")
    
    # Get market choice
    while True:
        choice = input(f"\n{Colors.BOLD}Enter the number of your chosen market (1-{len(MARKETS)}): {Colors.END}").strip()
        if choice in MARKETS:
            inputs['sub_type_id'] = MARKETS[choice]['id']
            inputs['market_name'] = MARKETS[choice]['name']
            print(f"{Colors.GREEN}✓ Selected: {MARKETS[choice]['name']}{Colors.END}")
            break
        else:
            print(f"{Colors.RED}❌ Please enter a valid number between 1 and {len(MARKETS)}{Colors.END}")
    
    print(f"\n{Colors.BOLD}{Colors.BLUE}📝 STEP 4: Choose Detail Level{Colors.END}")
    print("1. Level 3 - Basic match information")
    print("2. Level 4 - Detailed with odds (recommended for betting)")
    print("3. Level 5 - Most detailed (includes halftime data for live results)")
    
    while True:
        level_choice = input("Enter 1, 2, or 3: ").strip()
        if level_choice == "1":
            inputs['level'] = "3"
            break
        elif level_choice == "2":
            inputs['level'] = "4"
            break
        elif level_choice == "3":
            inputs['level'] = "5"
            break
        else:
            print(f"{Colors.RED}❌ Please enter 1, 2, or 3{Colors.END}")
    
    # Auto-refresh option
    print(f"\n{Colors.BOLD}{Colors.BLUE}📝 STEP 5: Auto-Refresh{Colors.END}")
    print("This is useful for live updates, but for most cases 'No' is fine")
    print("1. No (single request)")
    print("2. Yes (auto-refresh mode)")
    
    while True:
        auto_choice = input("Enter 1 or 2: ").strip()
        if auto_choice == "1":
            inputs['auto'] = "false"
            break
        elif auto_choice == "2":
            inputs['auto'] = "true"
            break
        else:
            print(f"{Colors.RED}❌ Please enter 1 or 2{Colors.END}")
    
    # Platform (always desktop for simplicity)
    inputs['platform'] = "desktop"
    inputs['view'] = "odileague"
    inputs['competition_id'] = "1"  # Football
    inputs['resource'] = "virtuals"
    
    return inputs

# ============================================
# BUILD API URL
# ============================================
def build_api_url(inputs):
    """Construct the API URL from user inputs"""
    
    # Format period
    period = f"{inputs['date']}+{inputs['time'].replace(':', '%3A')}"
    
    # Build URL parts
    url = f"{BASE_URL}?"
    url += f"competition_id={inputs['competition_id']}&"
    url += f"tab={inputs['tab']}&"
    url += f"period={period}&"
    url += f"sub_type_id={inputs['sub_type_id']}&"
    url += f"level={inputs['level']}&"
    url += f"platform={inputs['platform']}&"
    url += f"view={inputs['view']}&"
    url += f"auto={inputs['auto']}&"
    url += f"resource={inputs['resource']}"
    
    return url

# ============================================
# MAKE API CALL
# ============================================
def make_api_call(url):
    """Execute the API call and return response"""
    
    print(f"\n{Colors.BOLD}{Colors.YELLOW}🔍 Making API call...{Colors.END}")
    print(f"{Colors.BLUE}URL: {url}{Colors.END}")
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        
        if response.status_code == 200:
            print(f"{Colors.GREEN}✅ Success! Status Code: {response.status_code}{Colors.END}")
            return response.json()
        else:
            print(f"{Colors.RED}❌ Error! Status Code: {response.status_code}{Colors.END}")
            print(f"Response: {response.text}")
            return None
            
    except requests.exceptions.RequestException as e:
        print(f"{Colors.RED}❌ Connection Error: {e}{Colors.END}")
        return None

# ============================================
# DISPLAY RESULTS
# ============================================
def display_results(data, inputs):
    """Display the API response in a readable format"""
    
    if not data:
        return
    
    print(f"\n{Colors.BOLD}{Colors.GREEN}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.GREEN}           API RESPONSE SUMMARY{Colors.END}")
    print(f"{Colors.BOLD}{Colors.GREEN}{'='*60}{Colors.END}")
    
    # Show what we requested
    print(f"\n{Colors.BOLD}📋 YOUR REQUEST:{Colors.END}")
    print(f"• Date/Time: {inputs['date']} at {inputs['time']}")
    print(f"• Tab: {'Upcoming matches' if inputs['tab'] == '' else 'Live results'}")
    print(f"• Market: {inputs['market_name']} ({inputs['sub_type_id']})")
    print(f"• Level: {inputs['level']}")
    
    # Show response summary
    if 'data' in data:
        d = data['data']
        
        print(f"\n{Colors.BOLD}📊 DATA RECEIVED:{Colors.END}")
        
        # Show periods (upcoming rounds)
        if d.get('periods'):
            print(f"• Upcoming rounds: {len(d['periods'])}")
            for i, period in enumerate(d['periods'][:3]):  # Show first 3
                print(f"  {i+1}. Round {period.get('round_number')} at {period.get('start_time')}")
        
        # Show matches
        if d.get('matches'):
            print(f"• Matches found: {len(d['matches'])}")
            for i, match in enumerate(d['matches'][:3]):  # Show first 3 matches
                print(f"\n  {Colors.BOLD}Match {i+1}:{Colors.END}")
                print(f"  {match.get('home_team')} vs {match.get('away_team')}")
                print(f"  Start: {match.get('start_time')}")
                
                # Show markets for this match
                if 'markets' in match:
                    print(f"  {Colors.YELLOW}Markets available:{Colors.END}")
                    for market in match['markets']:
                        print(f"    • {market.get('odd_type')}")
                        for outcome in market.get('outcomes', [])[:3]:  # Show first 3 outcomes
                            print(f"      - {outcome.get('outcome_name')}: {outcome.get('odd_value')}")
        else:
            print("• No matches found for this time period")
    
    print(f"\n{Colors.GREEN}✅ Done!{Colors.END}")

# ============================================
# SAVE TO FILE OPTION
# ============================================
def save_to_file(data, url):
    """Option to save response to a file"""
    
    print(f"\n{Colors.BOLD}{Colors.BLUE}💾 Would you like to save the response to a file?{Colors.END}")
    print("1. Yes")
    print("2. No")
    
    choice = input("Enter 1 or 2: ").strip()
    
    if choice == "1":
        filename = f"odibets_response_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(filename, 'w') as f:
            json.dump({"url": url, "response": data}, f, indent=2)
        print(f"{Colors.GREEN}✓ Saved to {filename}{Colors.END}")

# ============================================
# MAIN PROGRAM
# ============================================
def main():
    """Main program function"""
    
    # Display welcome
    display_welcome()
    
    # Get user inputs
    inputs = get_user_inputs()
    
    # Show summary and confirm
    print(f"\n{Colors.BOLD}{Colors.BLUE}📋 SUMMARY OF YOUR CHOICES:{Colors.END}")
    print(f"• Date: {inputs['date']}")
    print(f"• Time: {inputs['time']}")
    print(f"• Tab: {'Upcoming' if inputs['tab'] == '' else 'Live results'}")
    print(f"• Market: {inputs['market_name']} ({inputs['sub_type_id']})")
    print(f"• Level: {inputs['level']}")
    print(f"• Auto-refresh: {inputs['auto']}")
    
    print(f"\n{Colors.YELLOW}Proceed with this API call?{Colors.END}")
    print("1. Yes, make the call")
    print("2. No, start over")
    print("3. Exit")
    
    choice = input("Enter 1, 2, or 3: ").strip()
    
    if choice == "1":
        # Build URL and make call
        url = build_api_url(inputs)
        data = make_api_call(url)
        
        if data:
            display_results(data, inputs)
            save_to_file(data, url)
    
    elif choice == "2":
        print(f"\n{Colors.YELLOW}Restarting...{Colors.END}")
        main()  # Restart
        return
    
    else:
        print(f"\n{Colors.GREEN}Goodbye!{Colors.END}")
        sys.exit(0)
    
    # Ask if user wants to make another call
    print(f"\n{Colors.BOLD}{Colors.BLUE}🔄 Would you like to make another API call?{Colors.END}")
    print("1. Yes")
    print("2. No, exit")
    
    if input("Enter 1 or 2: ").strip() == "1":
        main()
    else:
        print(f"\n{Colors.GREEN}Thanks for using the Odibets API Builder! Goodbye!{Colors.END}")

# ============================================
# RUN THE PROGRAM
# ============================================
if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print(f"\n\n{Colors.YELLOW}Program interrupted. Goodbye!{Colors.END}")
        sys.exit(0)
    except Exception as e:
        print(f"\n{Colors.RED}An unexpected error occurred: {e}{Colors.END}")
        print("Please try again or contact support.")
        sys.exit(1)