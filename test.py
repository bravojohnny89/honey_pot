#!/usr/bin/env python3
"""
ODIBETS API DIAGNOSTIC TOOL
Tests all aspects of the API to figure out why validation is failing
"""

import requests
import json
import time
import sqlite3
from datetime import datetime, timedelta
import sys
from typing import Dict, List, Any, Optional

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
# TEST 1: BASIC API CONNECTIVITY
# ============================================
def test_api_connectivity():
    """Test if we can connect to the API at all"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}📡 TEST 1: API Connectivity{Colors.END}")
    print(f"{'─'*50}")
    
    try:
        # Test with minimal parameters
        url = f"{BASE_URL}?competition_id=1&level=1&platform=desktop&view=odileague&resource=virtuals"
        response = requests.get(url, headers=HEADERS, timeout=10)
        
        print(f"URL: {url}")
        print(f"Status Code: {response.status_code}")
        print(f"Response Time: {response.elapsed.total_seconds():.2f} seconds")
        
        if response.status_code == 200:
            print(f"{Colors.GREEN}✓ API is reachable and responding{Colors.END}")
            
            # Check if response is JSON
            try:
                data = response.json()
                print(f"{Colors.GREEN}✓ Response is valid JSON{Colors.END}")
                print(f"  Response keys: {list(data.keys())}")
                return True, data
            except:
                print(f"{Colors.RED}✗ Response is not valid JSON{Colors.END}")
                print(f"  Raw response: {response.text[:200]}")
                return False, None
        else:
            print(f"{Colors.RED}✗ API returned error status{Colors.END}")
            print(f"  Response: {response.text[:200]}")
            return False, None
            
    except requests.exceptions.ConnectionError:
        print(f"{Colors.RED}✗ Connection Error - Cannot reach API{Colors.END}")
        return False, None
    except requests.exceptions.Timeout:
        print(f"{Colors.RED}✗ Timeout - API is too slow{Colors.END}")
        return False, None
    except Exception as e:
        print(f"{Colors.RED}✗ Unexpected error: {e}{Colors.END}")
        return False, None


# ============================================
# TEST 2: TIMESTAMP DISCOVERY
# ============================================
def test_timestamp_discovery():
    """Test getting available timestamps from API"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}📅 TEST 2: Timestamp Discovery{Colors.END}")
    print(f"{'─'*50}")
    
    url = f"{BASE_URL}?competition_id=1&tab=&level=3&platform=desktop&view=odileague&resource=virtuals"
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        data = response.json()
        
        if 'data' in data and 'periods' in data['data']:
            periods = data['data']['periods']
            print(f"Found {len(periods)} periods in response")
            
            if periods:
                print(f"\n{Colors.BOLD}Sample periods (first 5):{Colors.END}")
                for i, p in enumerate(periods[:5]):
                    print(f"  {i+1}. {p.get('start_time')} - Round {p.get('round_number')}")
                    print(f"     ID: {p.get('round_id')}, Season: {p.get('season_id')}")
                
                # Check if any periods are in the future
                now = datetime.now()
                future_periods = 0
                for p in periods:
                    try:
                        ts_str = p.get('start_time')
                        if ts_str:
                            ts = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                            if ts > now:
                                future_periods += 1
                    except:
                        pass
                
                print(f"\nTimestamps in future: {future_periods}")
                print(f"Timestamps in past: {len(periods) - future_periods}")
                
                return periods
            else:
                print(f"{Colors.YELLOW}⚠ No periods found in response{Colors.END}")
                return []
        else:
            print(f"{Colors.RED}✗ Unexpected response structure{Colors.END}")
            print(f"  Data keys: {data.get('data', {}).keys() if 'data' in data else 'No data field'}")
            return []
            
    except Exception as e:
        print(f"{Colors.RED}✗ Error: {e}{Colors.END}")
        return []


# ============================================
# TEST 3: STATUS FIELD ANALYSIS
# ============================================
def test_status_field_analysis(periods: List[Dict]):
    """Test what status values appear in matches"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}🔢 TEST 3: Status Field Analysis{Colors.END}")
    print(f"{'─'*50}")
    
    if not periods:
        print(f"{Colors.YELLOW}⚠ No periods to test{Colors.END}")
        return
    
    # Test a few periods
    test_periods = periods[:3]  # Test first 3 periods
    status_values = set()
    status_counts = {}
    match_examples = []
    
    for period in test_periods:
        ts = period['start_time']
        print(f"\n{Colors.BOLD}Testing period: {ts}{Colors.END}")
        
        formatted_ts = ts.replace(' ', '+')
        url = (f"{BASE_URL}?competition_id=1&tab=&period={formatted_ts}"
               f"&level=3&platform=desktop&view=odileague&auto=false&resource=virtuals")
        
        try:
            response = requests.get(url, headers=HEADERS, timeout=10)
            data = response.json()
            
            matches = data.get('data', {}).get('matches', [])
            print(f"  Matches found: {len(matches)}")
            
            if matches:
                period_statuses = {}
                for match in matches:
                    status = match.get('status')
                    status_str = str(status) if status is not None else "None"
                    
                    # Track status values
                    status_values.add(status_str)
                    period_statuses[status_str] = period_statuses.get(status_str, 0) + 1
                    
                    # Store example matches
                    if len(match_examples) < 5:
                        match_examples.append({
                            'timestamp': ts,
                            'home': match.get('home_team'),
                            'away': match.get('away_team'),
                            'status': status_str,
                            'status_type': type(status).__name__ if status is not None else "None",
                            'result': match.get('result', 'N/A'),
                            'previous_score': match.get('previous_score', 'N/A'),
                            'has_markets': 'markets' in match
                        })
                
                print(f"  Status distribution:")
                for s, count in period_statuses.items():
                    print(f"    • Status '{s}': {count} matches")
                    status_counts[s] = status_counts.get(s, 0) + count
            else:
                print(f"  {Colors.YELLOW}No matches in this period{Colors.END}")
                
            time.sleep(0.5)  # Be polite
            
        except Exception as e:
            print(f"  {Colors.RED}Error: {e}{Colors.END}")
    
    # Summary
    print(f"\n{Colors.BOLD}{Colors.GREEN}Status Field Summary:{Colors.END}")
    print(f"Unique status values seen: {sorted(list(status_values))}")
    print(f"\nStatus value types:")
    for val in sorted(list(status_values)):
        # Try to determine type
        if val.isdigit():
            print(f"  • '{val}' - Numeric string (can convert to int)")
        elif val == "None":
            print(f"  • '{val}' - Null/None value")
        else:
            print(f"  • '{val}' - String value")
    
    print(f"\n{Colors.BOLD}Status counts across all tested periods:{Colors.END}")
    for status, count in sorted(status_counts.items()):
        percentage = (count / sum(status_counts.values())) * 100
        print(f"  • Status '{status}': {count} matches ({percentage:.1f}%)")
    
    print(f"\n{Colors.BOLD}Example matches:{Colors.END}")
    for i, ex in enumerate(match_examples[:3]):
        print(f"\n  Example {i+1}:")
        print(f"    Timestamp: {ex['timestamp']}")
        print(f"    Match: {ex['home']} vs {ex['away']}")
        print(f"    Status: '{ex['status']}' (type: {ex['status_type']})")
        print(f"    Result: {ex['result']}")
        print(f"    Previous Score: {ex['previous_score']}")
        print(f"    Has Markets: {ex['has_markets']}")
    
    return status_values, status_counts, match_examples


# ============================================
# TEST 4: TAB PARAMETER COMPARISON
# ============================================
def test_tab_parameter_comparison(periods: List[Dict]):
    """Compare responses with different tab parameters"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}🔄 TEST 4: Tab Parameter Comparison{Colors.END}")
    print(f"{'─'*50}")
    
    if not periods:
        print(f"{Colors.YELLOW}⚠ No periods to test{Colors.END}")
        return
    
    # Test one period with different tab values
    test_ts = periods[0]['start_time']
    print(f"\n{Colors.BOLD}Testing with timestamp: {test_ts}{Colors.END}")
    
    tab_values = ["", "live", "upcoming", "results"]
    results = {}
    
    for tab in tab_values:
        print(f"\n  Tab = '{tab}':")
        formatted_ts = test_ts.replace(' ', '+')
        url = (f"{BASE_URL}?competition_id=1&tab={tab}&period={formatted_ts}"
               f"&level=3&platform=desktop&view=odileague&auto=false&resource=virtuals")
        
        try:
            response = requests.get(url, headers=HEADERS, timeout=10)
            data = response.json()
            
            matches = data.get('data', {}).get('matches', [])
            periods_in_response = data.get('data', {}).get('periods', [])
            markets = data.get('data', {}).get('markets', [])
            
            print(f"    Status: {response.status_code}")
            print(f"    Matches: {len(matches)}")
            print(f"    Periods in response: {len(periods_in_response)}")
            print(f"    Markets listed: {len(markets)}")
            
            if matches:
                # Check status of first match
                first_match = matches[0]
                status = first_match.get('status')
                print(f"    First match status: '{status}'")
                print(f"    First match: {first_match.get('home_team')} vs {first_match.get('away_team')}")
            
            results[tab] = {
                'match_count': len(matches),
                'periods_count': len(periods_in_response),
                'markets_count': len(markets)
            }
            
            time.sleep(0.5)
            
        except Exception as e:
            print(f"    {Colors.RED}Error: {e}{Colors.END}")
            results[tab] = {'error': str(e)}
    
    # Summary
    print(f"\n{Colors.BOLD}{Colors.GREEN}Tab Parameter Summary:{Colors.END}")
    for tab, res in results.items():
        tab_display = "EMPTY" if tab == "" else f"'{tab}'"
        if 'error' in res:
            print(f"  • Tab {tab_display}: {Colors.RED}Error{Colors.END}")
        else:
            print(f"  • Tab {tab_display}: {res['match_count']} matches, {res['periods_count']} periods, {res['markets_count']} markets")


# ============================================
# TEST 5: TIME SENSITIVITY TEST
# ============================================
def test_time_sensitivity():
    """Test if API returns different data based on current time"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}⏰ TEST 5: Time Sensitivity Test{Colors.END}")
    print(f"{'─'*50}")
    
    # Generate timestamps at different offsets
    now = datetime.now()
    timestamps_to_test = [
        (now - timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:00"),  # 2 hours ago
        (now - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:00"),  # 30 mins ago
        now.strftime("%Y-%m-%d %H:%M:00"),  # now
        (now + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:00"),  # 30 mins future
        (now + timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:00"),  # 2 hours future
    ]
    
    print(f"Current time: {now.strftime('%Y-%m-%d %H:%M:%S')}")
    
    for ts in timestamps_to_test:
        print(f"\n{Colors.BOLD}Testing timestamp: {ts}{Colors.END}")
        
        formatted_ts = ts.replace(' ', '+')
        url = (f"{BASE_URL}?competition_id=1&tab=&period={formatted_ts}"
               f"&level=3&platform=desktop&view=odileague&auto=false&resource=virtuals")
        
        try:
            response = requests.get(url, headers=HEADERS, timeout=10)
            data = response.json()
            
            matches = data.get('data', {}).get('matches', [])
            
            if matches:
                statuses = {}
                for match in matches:
                    status = str(match.get('status', 'unknown'))
                    statuses[status] = statuses.get(status, 0) + 1
                
                print(f"  Matches: {len(matches)}")
                print(f"  Status distribution: {statuses}")
                
                # Show first match as example
                first = matches[0]
                print(f"  Example: {first.get('home_team')} vs {first.get('away_team')}")
                print(f"    Status: {first.get('status')}")
                print(f"    Result: {first.get('result', 'N/A')}")
            else:
                print(f"  {Colors.YELLOW}No matches at this timestamp{Colors.END}")
                
            time.sleep(0.5)
            
        except Exception as e:
            print(f"  {Colors.RED}Error: {e}{Colors.END}")


# ============================================
# TEST 6: MARKET AVAILABILITY TEST
# ============================================
def test_market_availability(periods: List[Dict]):
    """Test what markets are actually available in responses"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}🎲 TEST 6: Market Availability Test{Colors.END}")
    print(f"{'─'*50}")
    
    if not periods:
        print(f"{Colors.YELLOW}⚠ No periods to test{Colors.END}")
        return
    
    # Test one period that has matches
    test_ts = None
    test_matches = None
    
    for period in periods[:5]:
        ts = period['start_time']
        formatted_ts = ts.replace(' ', '+')
        url = (f"{BASE_URL}?competition_id=1&tab=&period={formatted_ts}"
               f"&level=4&platform=desktop&view=odileague&auto=false&resource=virtuals")
        
        try:
            response = requests.get(url, headers=HEADERS, timeout=10)
            data = response.json()
            matches = data.get('data', {}).get('matches', [])
            
            if matches:
                test_ts = ts
                test_matches = matches
                print(f"{Colors.GREEN}Found period with matches: {ts}{Colors.END}")
                break
                
            time.sleep(0.5)
            
        except:
            continue
    
    if not test_matches:
        print(f"{Colors.RED}✗ Could not find any period with matches{Colors.END}")
        return
    
    # Analyze markets in this period
    print(f"\n{Colors.BOLD}Analyzing markets for {test_ts}{Colors.END}")
    
    all_markets_seen = set()
    market_details = []
    
    for match in test_matches[:2]:  # First 2 matches
        print(f"\nMatch: {match.get('home_team')} vs {match.get('away_team')}")
        print(f"  Status: {match.get('status')}")
        
        markets = match.get('markets', [])
        print(f"  Markets available: {len(markets)}")
        
        for market in markets:
            market_id = market.get('sub_type_id')
            market_name = market.get('odd_type')
            all_markets_seen.add(market_id)
            
            outcomes = market.get('outcomes', [])
            print(f"    • {market_name} ({market_id}): {len(outcomes)} outcomes")
            
            # Show sample odds
            for outcome in outcomes[:2]:  # First 2 outcomes
                print(f"      - {outcome.get('outcome_name')}: {outcome.get('odd_value')}")
            
            market_details.append({
                'id': market_id,
                'name': market_name,
                'outcome_count': len(outcomes)
            })
    
    print(f"\n{Colors.BOLD}{Colors.GREEN}Markets seen in response:{Colors.END}")
    for market in sorted(list(all_markets_seen)):
        print(f"  • {market}")
    
    # Compare with our ALL_MARKETS list
    our_markets = {m['id'] for m in ALL_MARKETS}
    missing_from_ours = all_markets_seen - our_markets
    missing_from_api = our_markets - all_markets_seen
    
    if missing_from_ours:
        print(f"\n{Colors.YELLOW}Markets API has that we DON'T:{Colors.END}")
        for m in missing_from_ours:
            print(f"  • {m}")
    
    if missing_from_api:
        print(f"\n{Colors.YELLOW}Markets we expect that API DOESN'T have:{Colors.END}")
        for m in missing_from_api:
            print(f"  • {m}")


# ============================================
# TEST 7: RESPONSE STRUCTURE ANALYSIS
# ============================================
def test_response_structure():
    """Analyze the full response structure"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}📊 TEST 7: Response Structure Analysis{Colors.END}")
    print(f"{'─'*50}")
    
    url = f"{BASE_URL}?competition_id=1&tab=&level=4&platform=desktop&view=odileague&resource=virtuals"
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        data = response.json()
        
        print(f"{Colors.GREEN}Got response with keys: {list(data.keys())}{Colors.END}")
        
        if 'data' in data:
            data_keys = list(data['data'].keys())
            print(f"data object keys: {data_keys}")
            
            # Check each key
            for key in data_keys:
                value = data['data'][key]
                value_type = type(value).__name__
                if isinstance(value, list):
                    print(f"  • {key}: {value_type} with {len(value)} items")
                    if value and len(value) > 0:
                        print(f"    First item sample: {value[0] if value else 'empty'}")
                else:
                    print(f"  • {key}: {value_type}")
        
        # Try different level values
        print(f"\n{Colors.BOLD}Testing different level values:{Colors.END}")
        for level in [1, 2, 3, 4, 5]:
            test_url = f"{BASE_URL}?competition_id=1&tab=&level={level}&platform=desktop&view=odileague&resource=virtuals"
            try:
                test_response = requests.get(test_url, headers=HEADERS, timeout=5)
                test_data = test_response.json()
                data_obj = test_data.get('data', {})
                keys = list(data_obj.keys())
                print(f"  Level {level}: returns keys {keys}")
            except:
                print(f"  Level {level}: {Colors.RED}Error{Colors.END}")
            time.sleep(0.3)
            
    except Exception as e:
        print(f"{Colors.RED}Error: {e}{Colors.END}")


# ============================================
# MAIN DIAGNOSTIC FUNCTION
# ============================================
def run_full_diagnostic():
    """Run all diagnostic tests"""
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   ODIBETS API FULL DIAGNOSTIC TOOL{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # Test 1: Basic Connectivity
    connected, initial_data = test_api_connectivity()
    if not connected:
        print(f"\n{Colors.RED}✗ Cannot connect to API. Stopping diagnostics.{Colors.END}")
        return
    
    # Test 2: Timestamp Discovery
    periods = test_timestamp_discovery()
    
    # Test 3: Status Field Analysis
    if periods:
        status_values, status_counts, examples = test_status_field_analysis(periods)
    else:
        print(f"\n{Colors.YELLOW}⚠ Skipping status analysis - no periods found{Colors.END}")
    
    # Test 4: Tab Parameter Comparison
    if periods:
        test_tab_parameter_comparison(periods)
    
    # Test 5: Time Sensitivity
    test_time_sensitivity()
    
    # Test 6: Market Availability
    if periods:
        test_market_availability(periods)
    
    # Test 7: Response Structure
    test_response_structure()
    
    # Final Summary and Recommendations
    print(f"\n{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   DIAGNOSTIC COMPLETE - RECOMMENDATIONS{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*60}{Colors.END}")
    
    # Analyze what we found and give recommendations
    print(f"\n{Colors.BOLD}Based on the tests, here's what might be wrong:{Colors.END}")
    
    if not periods:
        print(f"{Colors.RED}  • No timestamps found - API might be down or changed{Colors.END}")
    
    if periods and len(periods) == 0:
        print(f"{Colors.YELLOW}  • Periods array is empty - no upcoming matches?{Colors.END}")
    
    # Check if we saw any status "0"
    if 'status_values' in locals() and status_values:
        if '0' not in status_values and 0 not in status_values:
            print(f"{Colors.YELLOW}  • No status '0' found - pre-match might use different value{Colors.END}")
            print(f"    Status values seen: {sorted(list(status_values))}")
    
    print(f"\n{Colors.BOLD}{Colors.GREEN}Suggested fixes for main tool:{Colors.END}")
    print(f"  1. Update validation to recognize these status values: {sorted(list(status_values)) if 'status_values' in locals() else 'unknown'}")
    print(f"  2. Check if timestamps need to be in a specific timezone")
    print(f"  3. Verify that the API returns matches for the timestamps you're querying")
    print(f"  4. Consider using a different level parameter for validation")
    
    print(f"\n{Colors.BOLD}To fix your main tool, update the validate_timestamp function to handle the actual status values we found.{Colors.END}")


# ============================================
# SIMPLE QUICK TEST
# ============================================
def quick_focus_test():
    """Quick test focused on the validation problem"""
    print(f"{Colors.BOLD}{Colors.HEADER}🔍 QUICK FOCUS TEST - Validation Issue{Colors.END}")
    print(f"{'─'*50}")
    
    # Get current timestamps
    url = f"{BASE_URL}?competition_id=1&tab=&level=3&platform=desktop&view=odileague&resource=virtuals"
    response = requests.get(url, headers=HEADERS)
    data = response.json()
    periods = data.get('data', {}).get('periods', [])
    
    if not periods:
        print(f"{Colors.RED}No periods found{Colors.END}")
        return
    
    print(f"Found {len(periods)} periods")
    
    # Test each period to see what status values appear
    print(f"\n{Colors.BOLD}Testing each period's match status:{Colors.END}")
    
    for i, period in enumerate(periods[:5]):  # Test first 5
        ts = period['start_time']
        print(f"\n{i+1}. Period: {ts}")
        
        test_url = f"{BASE_URL}?competition_id=1&tab=&period={ts.replace(' ', '+')}&level=3&platform=desktop&view=odileague&resource=virtuals"
        test_response = requests.get(test_url, headers=HEADERS)
        test_data = test_response.json()
        matches = test_data.get('data', {}).get('matches', [])
        
        if not matches:
            print(f"   {Colors.YELLOW}No matches{Colors.END}")
            continue
        
        print(f"   Matches: {len(matches)}")
        status_counts = {}
        for match in matches:
            status = match.get('status')
            status_str = str(status) if status is not None else "None"
            status_counts[status_str] = status_counts.get(status_str, 0) + 1
        
        print(f"   Status distribution: {status_counts}")
        
        # Show first match details
        if matches:
            m = matches[0]
            print(f"   Example: {m.get('home_team')} vs {m.get('away_team')}")
            print(f"     Status: {m.get('status')} (type: {type(m.get('status')).__name__})")
            print(f"     Result: {m.get('result', 'N/A')}")
        
        time.sleep(0.5)


# ============================================
# MAIN MENU
# ============================================
def main():
    """Main menu for diagnostic tool"""
    print(f"\n{Colors.BOLD}{Colors.HEADER}🩺 ODIBETS API DIAGNOSTIC TOOL{Colors.END}")
    print(f"{Colors.BOLD}{Colors.BLUE}{'='*50}{Colors.END}")
    
    while True:
        print(f"\n{Colors.BOLD}Choose diagnostic mode:{Colors.END}")
        print("1. Run full diagnostic (all tests)")
        print("2. Quick focus test (validation issue only)")
        print("3. Test specific timestamp")
        print("4. Exit")
        
        choice = input(f"\n{Colors.BOLD}Enter choice (1-4): {Colors.END}").strip()
        
        if choice == "1":
            run_full_diagnostic()
        elif choice == "2":
            quick_focus_test()
        elif choice == "3":
            ts = input("Enter timestamp (YYYY-MM-DD HH:MM:SS): ").strip()
            # Create a simple test function for specific timestamp
            from test_specific import test_specific_timestamp
            test_specific_timestamp(ts)
        elif choice == "4":
            print(f"{Colors.GREEN}Goodbye!{Colors.END}")
            sys.exit(0)
        else:
            print(f"{Colors.RED}Invalid choice{Colors.END}")


# ============================================
# HELPER FUNCTION FOR SPECIFIC TIMESTAMP
# ============================================
def test_specific_timestamp(timestamp: str):
    """Test a specific timestamp in detail"""
    print(f"\n{Colors.BOLD}{Colors.BLUE}Testing specific timestamp: {timestamp}{Colors.END}")
    print(f"{'─'*50}")
    
    formatted_ts = timestamp.replace(' ', '+')
    
    # Test with different tab parameters
    for tab in ["", "live"]:
        print(f"\n{Colors.BOLD}With tab='{tab}':{Colors.END}")
        url = (f"{BASE_URL}?competition_id=1&tab={tab}&period={formatted_ts}"
               f"&level=4&platform=desktop&view=odileague&resource=virtuals")
        
        try:
            response = requests.get(url, headers=HEADERS, timeout=10)
            print(f"  Status: {response.status_code}")
            
            if response.status_code == 200:
                data = response.json()
                matches = data.get('data', {}).get('matches', [])
                print(f"  Matches: {len(matches)}")
                
                if matches:
                    for i, match in enumerate(matches[:2]):  # First 2 matches
                        print(f"\n  Match {i+1}:")
                        print(f"    {match.get('home_team')} vs {match.get('away_team')}")
                        print(f"    Status: {match.get('status')} (type: {type(match.get('status')).__name__})")
                        print(f"    Result: {match.get('result', 'N/A')}")
                        
                        if 'markets' in match:
                            print(f"    Markets: {len(match['markets'])}")
                            for m in match['markets'][:2]:  # First 2 markets
                                print(f"      • {m.get('odd_type')}")
            else:
                print(f"  Error: {response.text[:200]}")
                
        except Exception as e:
            print(f"  Error: {e}")
        
        time.sleep(0.5)


if __name__ == "__main__":
    # Add ALL_MARKETS for reference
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
    
    main()