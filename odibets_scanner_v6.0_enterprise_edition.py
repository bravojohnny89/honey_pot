#!/usr/bin/env python3
"""
ODIBETS ULTIMATE SCANNER v6.0 - ENTERPRISE EDITION
Features:
- Two-level worker hierarchy with centralized market pool
- Real-time monitoring dashboard
- Single and Continuous modes
- Smart duplicate detection
- Timer-based filtering
- Comprehensive statistics
- Live progress tracking
- Worker specialization
- Auto-scaling capabilities
"""

import requests
import json
import time
import sqlite3
from datetime import datetime, timedelta
from collections import deque
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue
from typing import List, Dict, Any, Optional, Set, Tuple
import os
import uuid
from dataclasses import dataclass
from enum import Enum
import signal
import psutil
from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, BarColumn, TextColumn
from rich.layout import Layout
from rich.text import Text
from rich import box
import curses
import argparse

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
    {"id": "1X2", "name": "Match Winner", "priority": 1, "avg_time": 0.8},
    {"id": "DC", "name": "Double Chance", "priority": 2, "avg_time": 0.7},
    {"id": "GG", "name": "Both Teams to Score", "priority": 2, "avg_time": 0.6},
    {"id": "TG15", "name": "Over/Under 1.5", "priority": 3, "avg_time": 0.6},
    {"id": "TG25", "name": "Over/Under 2.5", "priority": 3, "avg_time": 0.6},
    {"id": "TG35", "name": "Over/Under 3.5", "priority": 3, "avg_time": 0.6},
    {"id": "CS", "name": "Correct Score", "priority": 4, "avg_time": 1.2},
    {"id": "HS", "name": "Half-Time Result", "priority": 4, "avg_time": 0.8},
    {"id": "H1X2", "name": "Half-Time Result (alt)", "priority": 4, "avg_time": 0.8},
    {"id": "DR", "name": "Half-Time/Full-Time", "priority": 5, "avg_time": 1.0},
    {"id": "FTS", "name": "First Team to Score", "priority": 5, "avg_time": 0.9},
    {"id": "HX1", "name": "Handicap -1", "priority": 4, "avg_time": 0.8},
    {"id": "HX2", "name": "Handicap -2", "priority": 4, "avg_time": 0.8},
    {"id": "MG", "name": "Multi-Goals", "priority": 5, "avg_time": 0.7},
    {"id": "TG", "name": "Total Goals", "priority": 3, "avg_time": 0.6},
    {"id": "TGOE", "name": "Total Goals Odd/Even", "priority": 4, "avg_time": 0.6},
    {"id": "1X2OU15", "name": "1X2 + Over/Under 1.5", "priority": 5, "avg_time": 1.1},
    {"id": "1X2OU25", "name": "1X2 + Over/Under 2.5", "priority": 5, "avg_time": 1.1},
    {"id": "T1G", "name": "Team 1 Goal/No Goal", "priority": 4, "avg_time": 0.7},
    {"id": "T2G", "name": "Team 2 Goal/No Goal", "priority": 4, "avg_time": 0.7},
    {"id": "TFG", "name": "Time of First Goal", "priority": 5, "avg_time": 1.0}
]

# Scanning settings
MAX_TIMESTAMP_WORKERS = 4
MARKET_POOL_SIZE = 15
REQUEST_DELAY = 0.3
COMPETITION_ID = "1"
VIEW = "odileague"
PLATFORM = "desktop"
LEVEL = "4"

# Timer settings
MIN_TIME_REMAINING = 30
TIMESTAMP_CHECK_INTERVAL = 5

# Mode settings
CONTINUOUS_SCAN_INTERVAL = 60
MAX_CONSECUTIVE_EMPTY_SCANS = 3

# Monitoring settings
REFRESH_INTERVAL = 1  # Dashboard refresh rate in seconds
HISTORY_LENGTH = 100  # Number of historical data points to keep

# ============================================
# ENUMS AND DATA CLASSES
# ============================================

class WorkerStatus(Enum):
    IDLE = "idle"
    BUSY = "busy" 
    PAUSED = "paused"
    ERROR = "error"
    STOPPED = "stopped"
    INITIALIZING = "initializing"

class TaskPriority(Enum):
    CRITICAL = 1  # < 60 seconds remaining
    HIGH = 2      # < 5 minutes remaining
    MEDIUM = 3    # < 15 minutes remaining
    LOW = 4       # > 15 minutes remaining
    BACKGROUND = 5 # No time pressure

@dataclass
class MarketTask:
    """Represents a task for a market worker"""
    task_id: str
    timestamp: str
    market: Dict
    batch_id: str
    mode: str
    submitted_at: float
    priority: int
    retry_count: int = 0
    max_retries: int = 3
    estimated_duration: float = 1.0

@dataclass
class TaskResult:
    """Result of a market task"""
    task_id: str
    worker_id: int
    timestamp: str
    market_id: str
    market_name: str
    success: bool
    matches_found: int
    odds_saved: int
    duration_ms: int
    error: Optional[str] = None
    retry_count: int = 0

@dataclass
class TimestampProgress:
    """Progress tracking for a timestamp"""
    timestamp: str
    total_markets: int
    completed_markets: int = 0
    failed_markets: int = 0
    total_matches: int = 0
    total_odds: int = 0
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    status: str = "pending"
    worker_id: Optional[int] = None

# ============================================
# COLOR SCHEME (Fallback if rich not available)
# ============================================

class Colors:
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    RED = '\033[91m'
    CYAN = '\033[96m'
    WHITE = '\033[97m'
    BOLD = '\033[1m'
    UNDERLINE = '\033[4m'
    END = '\033[0m'

# ============================================
# ADVANCED MONITORING SYSTEM
# ============================================

class MonitoringSystem:
    """
    Comprehensive monitoring system with real-time dashboards
    """
    
    def __init__(self, use_rich: bool = True):
        self.use_rich = use_rich
        self.console = Console() if use_rich else None
        self.history = deque(maxlen=HISTORY_LENGTH)
        self.metrics_lock = threading.Lock()
        
        # Performance metrics
        self.metrics = {
            'start_time': datetime.now(),
            'api_calls': 0,
            'api_success': 0,
            'api_failed': 0,
            'matches_found': 0,
            'odds_saved': 0,
            'tasks_submitted': 0,
            'tasks_completed': 0,
            'tasks_failed': 0,
            'tasks_retried': 0,
            'avg_response_time': 0,
            'peak_workers': 0,
            'queue_peak': 0
        }
        
        # Rate tracking
        self.rate_history = deque(maxlen=60)  # Last 60 seconds
        self.last_rate_update = time.time()
        
        # Alert system
        self.alerts = deque(maxlen=50)
        self.alert_levels = {'info': 0, 'warning': 1, 'error': 2, 'critical': 3}
        
        # Start monitoring thread
        self.monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self.monitor_thread.start()
    
    def _monitor_loop(self):
        """Background monitoring loop"""
        while True:
            time.sleep(5)
            self._update_rates()
            self._check_thresholds()
    
    def _update_rates(self):
        """Update rate calculations"""
        with self.metrics_lock:
            now = time.time()
            elapsed = now - self.last_rate_update
            
            if elapsed >= 1:
                calls_per_sec = (self.metrics['api_calls'] - 
                                (self.rate_history[-1][1] if self.rate_history else 0)) / elapsed
                self.rate_history.append((now, self.metrics['api_calls'], calls_per_sec))
                self.last_rate_update = now
    
    def _check_thresholds(self):
        """Check for threshold violations"""
        with self.metrics_lock:
            # Check error rate
            if self.metrics['api_calls'] > 0:
                error_rate = self.metrics['api_failed'] / self.metrics['api_calls']
                if error_rate > 0.2:  # 20% error rate
                    self.add_alert('warning', f"High error rate: {error_rate:.1%}")
                elif error_rate > 0.4:
                    self.add_alert('critical', f"Critical error rate: {error_rate:.1%}")
    
    def add_alert(self, level: str, message: str):
        """Add an alert to the system"""
        self.alerts.append({
            'time': datetime.now(),
            'level': level,
            'message': message,
            'level_value': self.alert_levels.get(level, 0)
        })
    
    def update_metrics(self, **kwargs):
        """Update metrics with thread safety"""
        with self.metrics_lock:
            for key, value in kwargs.items():
                if key in self.metrics:
                    if isinstance(value, (int, float)):
                        self.metrics[key] += value
                    else:
                        self.metrics[key] = value
    
    def set_metric(self, key: str, value):
        """Set a metric directly"""
        with self.metrics_lock:
            if key in self.metrics:
                self.metrics[key] = value
    
    def get_metrics(self) -> Dict:
        """Get current metrics snapshot"""
        with self.metrics_lock:
            return self.metrics.copy()
    
    def get_rates(self) -> Dict:
        """Get current rates"""
        with self.metrics_lock:
            if self.rate_history:
                _, _, current_rate = self.rate_history[-1]
            else:
                current_rate = 0
            
            avg_rate = sum(r[2] for r in self.rate_history) / max(len(self.rate_history), 1)
            
            return {
                'current_rate': current_rate,
                'avg_rate': avg_rate,
                'peak_rate': max([r[2] for r in self.rate_history]) if self.rate_history else 0
            }
    
    def format_dashboard(self, system_status: Dict) -> str:
        """Format dashboard for console display"""
        if self.use_rich:
            return self._format_rich_dashboard(system_status)
        else:
            return self._format_simple_dashboard(system_status)
    
    def _format_rich_dashboard(self, system_status: Dict) -> str:
        """Create rich formatted dashboard"""
        if not self.console:
            return ""
        
        layout = Layout()
        layout.split_column(
            Layout(name="header", size=3),
            Layout(name="main"),
            Layout(name="footer", size=3)
        )
        
        layout["main"].split_row(
            Layout(name="left"),
            Layout(name="right")
        )
        
        layout["left"].split_column(
            Layout(name="timestamp_workers"),
            Layout(name="market_pool"),
            Layout(name="queue_status")
        )
        
        layout["right"].split_column(
            Layout(name="performance"),
            Layout(name="alerts"),
            Layout(name="history")
        )
        
        # Header
        metrics = self.get_metrics()
        rates = self.get_rates()
        uptime = datetime.now() - metrics['start_time']
        
        header_text = Text()
        header_text.append("📊 ODIBETS ULTIMATE SCANNER v6.0", style="bold cyan")
        header_text.append(f" | Uptime: {str(uptime).split('.')[0]}", style="white")
        header_text.append(f" | Rate: {rates['current_rate']:.1f}/s", style="green")
        layout["header"].update(Panel(header_text, style="bold blue"))
        
        # Timestamp Workers
        ts_table = Table(title="📅 Timestamp Workers", box=box.ROUNDED)
        ts_table.add_column("Worker", style="cyan")
        ts_table.add_column("Status", style="yellow")
        ts_table.add_column("Timestamp", style="white")
        ts_table.add_column("Progress", style="green")
        
        for wid, info in system_status.get('timestamp_workers', {}).items():
            status_color = {
                'busy': 'yellow',
                'idle': 'green',
                'error': 'red'
            }.get(info['status'], 'white')
            
            ts_table.add_row(
                f"W{wid}",
                f"[{status_color}]{info['status']}[/]",
                info.get('current_timestamp', '')[:16] + '...',
                f"{info.get('progress', 0)}%"
            )
        
        layout["timestamp_workers"].update(Panel(ts_table))
        
        # Market Pool
        market_table = Table(title="⚙️ Market Worker Pool", box=box.ROUNDED)
        market_table.add_column("Worker", style="cyan")
        market_table.add_column("Status", style="yellow")
        market_table.add_column("Current Task", style="white")
        market_table.add_column("Tasks", style="green")
        
        for wid, info in system_status.get('market_pool', {}).items():
            status_color = {
                'busy': 'yellow',
                'idle': 'green',
                'error': 'red'
            }.get(info['status'], 'white')
            
            market_table.add_row(
                f"MW{wid}",
                f"[{status_color}]{info['status']}[/]",
                info.get('current_task', 'Idle')[:20],
                str(info.get('tasks_completed', 0))
            )
        
        layout["market_pool"].update(Panel(market_table))
        
        # Queue Status
        queue_info = system_status.get('queue', {})
        queue_progress = Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        )
        
        queue_task = queue_progress.add_task(
            "[cyan]Queue Load", 
            total=queue_info.get('capacity', 100),
            completed=queue_info.get('size', 0)
        )
        
        layout["queue_status"].update(Panel(
            queue_progress,
            title="📥 Task Queue",
            border_style="blue"
        ))
        
        # Performance Metrics
        perf_table = Table(title="📈 Performance", box=box.SIMPLE)
        perf_table.add_column("Metric", style="cyan")
        perf_table.add_column("Value", style="green")
        
        perf_table.add_row("API Calls", str(metrics['api_calls']))
        perf_table.add_row("Success Rate", f"{(metrics['api_success']/max(metrics['api_calls'],1)*100):.1f}%")
        perf_table.add_row("Matches Found", str(metrics['matches_found']))
        perf_table.add_row("Odds Saved", str(metrics['odds_saved']))
        perf_table.add_row("Tasks Completed", str(metrics['tasks_completed']))
        perf_table.add_row("Avg Response", f"{metrics['avg_response_time']:.1f}ms")
        
        layout["performance"].update(Panel(perf_table))
        
        # Alerts
        alert_text = Text()
        for alert in list(self.alerts)[-5:]:
            color = {
                'info': 'blue',
                'warning': 'yellow',
                'error': 'red',
                'critical': 'red bold'
            }.get(alert['level'], 'white')
            
            alert_text.append(f"[{alert['level'].upper()}] ", style=color)
            alert_text.append(f"{alert['message']}\n", style='white')
        
        layout["alerts"].update(Panel(alert_text, title="⚠️ Alerts", border_style="yellow"))
        
        # History Graph
        history_text = Text()
        if self.rate_history:
            rates = [r[2] for r in self.rate_history]
            max_rate = max(rates) if rates else 1
            graph_width = 40
            
            for rate in rates[-10:]:
                bar_len = int((rate / max_rate) * graph_width)
                bar = "█" * bar_len + "░" * (graph_width - bar_len)
                history_text.append(f"{rate:5.1f}/s [{bar}]\n")
        
        layout["history"].update(Panel(history_text, title="📊 Rate History", border_style="blue"))
        
        # Footer
        footer_text = Text()
        mode = system_status.get('mode', 'Unknown')
        active_workers = system_status.get('active_workers', 0)
        footer_text.append(f"Mode: {mode} | Active Workers: {active_workers} | Press Ctrl+C to stop")
        layout["footer"].update(Panel(footer_text, style="bold white"))
        
        return layout
    
    def _format_simple_dashboard(self, system_status: Dict) -> str:
        """Create simple text dashboard for terminals without rich"""
        metrics = self.get_metrics()
        rates = self.get_rates()
        uptime = datetime.now() - metrics['start_time']
        
        lines = []
        lines.append(f"{Colors.BOLD}{Colors.HEADER}{'='*80}{Colors.END}")
        lines.append(f"{Colors.BOLD}{Colors.HEADER}   ODIBETS ULTIMATE SCANNER v6.0{Colors.END}")
        lines.append(f"{Colors.BOLD}{Colors.HEADER}{'='*80}{Colors.END}")
        lines.append(f"")
        
        # System Info
        lines.append(f"{Colors.BOLD}System Info:{Colors.END}")
        lines.append(f"  Uptime: {str(uptime).split('.')[0]}")
        lines.append(f"  Mode: {system_status.get('mode', 'Unknown')}")
        lines.append(f"  Current Rate: {rates['current_rate']:.1f} calls/s")
        lines.append(f"")
        
        # Timestamp Workers
        lines.append(f"{Colors.BOLD}{Colors.BLUE}📅 Timestamp Workers:{Colors.END}")
        for wid, info in system_status.get('timestamp_workers', {}).items():
            status_color = Colors.GREEN if info['status'] == 'idle' else Colors.YELLOW
            lines.append(f"  Worker {wid}: {status_color}{info['status']}{Colors.END} - "
                        f"{info.get('current_timestamp', 'No task')} ({info.get('progress', 0)}%)")
        
        # Market Pool
        lines.append(f"\n{Colors.BOLD}{Colors.GREEN}⚙️ Market Worker Pool:{Colors.END}")
        busy = sum(1 for w in system_status.get('market_pool', {}).values() if w['status'] == 'busy')
        idle = sum(1 for w in system_status.get('market_pool', {}).values() if w['status'] == 'idle')
        error = sum(1 for w in system_status.get('market_pool', {}).values() if w['status'] == 'error')
        lines.append(f"  Workers: {busy} busy, {idle} idle, {error} error")
        
        # Queue
        queue_info = system_status.get('queue', {})
        queue_pct = (queue_info.get('size', 0) / max(queue_info.get('capacity', 1), 1)) * 100
        bar_len = 30
        filled = int((queue_pct / 100) * bar_len)
        bar = f"{Colors.YELLOW}{'█' * filled}{Colors.END}{'░' * (bar_len - filled)}"
        lines.append(f"\n{Colors.BOLD}Queue: [{bar}] {queue_info.get('size', 0)}/{queue_info.get('capacity', 100)}")
        
        # Performance
        lines.append(f"\n{Colors.BOLD}{Colors.BLUE}📈 Performance:{Colors.END}")
        lines.append(f"  API Calls: {metrics['api_calls']} (Success: {metrics['api_success']}, Failed: {metrics['api_failed']})")
        lines.append(f"  Success Rate: {(metrics['api_success']/max(metrics['api_calls'],1)*100):.1f}%")
        lines.append(f"  Matches Found: {metrics['matches_found']}")
        lines.append(f"  Odds Saved: {metrics['odds_saved']}")
        lines.append(f"  Tasks: {metrics['tasks_completed']} completed, {metrics['tasks_failed']} failed")
        
        # Alerts
        if self.alerts:
            lines.append(f"\n{Colors.BOLD}{Colors.YELLOW}⚠️ Recent Alerts:{Colors.END}")
            for alert in list(self.alerts)[-3:]:
                alert_time = alert['time'].strftime('%H:%M:%S')
                level_color = {
                    'info': Colors.BLUE,
                    'warning': Colors.YELLOW,
                    'error': Colors.RED,
                    'critical': Colors.RED + Colors.BOLD
                }.get(alert['level'], Colors.END)
                lines.append(f"  [{alert_time}] {level_color}{alert['level'].upper()}{Colors.END}: {alert['message']}")
        
        lines.append(f"\n{Colors.BOLD}{Colors.GREEN}Press Ctrl+C to stop{Colors.END}")
        
        return '\n'.join(lines)


# ============================================
# DATABASE MANAGER
# ============================================

class DatabaseManager:
    """Centralized database connection manager with connection pooling"""
    
    def __init__(self, max_connections: int = 10):
        self.max_connections = max_connections
        self.connection_pool = queue.Queue(max_connections)
        self.lock = threading.Lock()
        self._initialize_pool()
        self._setup_databases()
    
    def _initialize_pool(self):
        """Initialize database connection pool"""
        for _ in range(self.max_connections):
            conn = sqlite3.connect('odibets_data.db', timeout=30)
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('PRAGMA synchronous=NORMAL')
            self.connection_pool.put(conn)
    
    def _setup_databases(self):
        """Set up database schema"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        # Timestamps table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS timestamps (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT UNIQUE,
                round_id TEXT,
                round_number TEXT,
                season_id TEXT,
                has_matches INTEGER DEFAULT 0,
                validation_status TEXT,
                validation_time TIMESTAMP,
                processing_started TIMESTAMP,
                processing_completed TIMESTAMP,
                processing_status TEXT DEFAULT 'pending',
                worker_id INTEGER,
                batch_id TEXT,
                first_seen TIMESTAMP,
                last_seen TIMESTAMP,
                last_collected TIMESTAMP,
                collection_count INTEGER DEFAULT 0,
                timer_check_time TIMESTAMP,
                seconds_remaining INTEGER,
                timer_status TEXT,
                market_workers_used INTEGER,
                peak_concurrent_markets INTEGER,
                avg_market_duration_ms INTEGER
            )
        ''')
        
        # Collection history table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS collection_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                collection_time TIMESTAMP,
                batch_id TEXT,
                mode TEXT,
                worker_id INTEGER,
                matches_collected INTEGER,
                odds_collected INTEGER,
                duration_ms INTEGER,
                status TEXT,
                error_message TEXT
            )
        ''')
        
        # Timer check log table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS timer_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                check_time TIMESTAMP,
                seconds_remaining INTEGER,
                should_process INTEGER,
                action_taken TEXT,
                batch_id TEXT
            )
        ''')
        
        # Validation results table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS validations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                validated_at TIMESTAMP,
                match_count INTEGER,
                pre_match_count INTEGER,
                live_count INTEGER,
                finished_count INTEGER,
                unknown_count INTEGER,
                is_valid INTEGER,
                validation_message TEXT,
                FOREIGN KEY (timestamp) REFERENCES timestamps(timestamp)
            )
        ''')
        
        # API responses table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS api_responses (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                market_id TEXT,
                request_url TEXT,
                response_json TEXT,
                fetched_at TIMESTAMP,
                status_code INTEGER,
                match_count INTEGER DEFAULT 0,
                worker_id INTEGER,
                duration_ms INTEGER,
                saved_successfully INTEGER DEFAULT 1,
                UNIQUE(timestamp, market_id)
            )
        ''')
        
        # Matches table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS matches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                parent_match_id TEXT UNIQUE,
                home_team TEXT,
                away_team TEXT,
                start_time TEXT,
                round_id TEXT,
                season_id TEXT,
                match_status TEXT,
                match_status_type TEXT,
                has_markets INTEGER DEFAULT 0,
                result TEXT,
                previous_score TEXT,
                match_state TEXT,
                first_seen TIMESTAMP,
                last_updated TIMESTAMP
            )
        ''')
        
        # Odds table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS odds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                parent_match_id TEXT,
                market_id TEXT,
                outcome_name TEXT,
                odd_value TEXT,
                fetched_at TIMESTAMP,
                batch_id TEXT,
                worker_id INTEGER,
                FOREIGN KEY (parent_match_id) REFERENCES matches(parent_match_id)
            )
        ''')
        
        # Batches table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS batches (
                id TEXT PRIMARY KEY,
                session_id TEXT,
                created_at TIMESTAMP,
                timestamp_count INTEGER,
                market_count INTEGER,
                total_tasks INTEGER,
                completed_tasks INTEGER DEFAULT 0,
                failed_tasks INTEGER DEFAULT 0,
                skipped_timer_tasks INTEGER DEFAULT 0,
                duplicate_skipped INTEGER DEFAULT 0,
                status TEXT DEFAULT 'active',
                completed_at TIMESTAMP,
                mode TEXT
            )
        ''')
        
        # Worker statistics table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS worker_stats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                worker_id INTEGER,
                session_id TEXT,
                timestamps_processed INTEGER DEFAULT 0,
                api_calls_made INTEGER DEFAULT 0,
                matches_saved INTEGER DEFAULT 0,
                odds_saved INTEGER DEFAULT 0,
                start_time TIMESTAMP,
                last_active TIMESTAMP
            )
        ''')
        
        # Market worker logs
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS market_worker_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                market_id TEXT,
                worker_id INTEGER,
                parent_timestamp_worker INTEGER,
                start_time TIMESTAMP,
                end_time TIMESTAMP,
                duration_ms INTEGER,
                status TEXT,
                matches_found INTEGER,
                odds_saved INTEGER,
                error_message TEXT
            )
        ''')
        
        # System performance
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS system_performance (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                snapshot_time TIMESTAMP,
                active_timestamp_workers INTEGER,
                active_market_workers INTEGER,
                queue_depth INTEGER,
                memory_usage_mb REAL,
                cpu_percent REAL,
                api_calls_per_second REAL
            )
        ''')
        
        conn.commit()
        self.return_connection(conn)
        
        # Tracking database
        conn = sqlite3.connect('process_tracking.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS process_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TIMESTAMP,
                event_type TEXT,
                details TEXT,
                stats_snapshot TEXT
            )
        ''')
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS errors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TIMESTAMP,
                error_type TEXT,
                error_message TEXT,
                context TEXT,
                worker_id INTEGER,
                recovered INTEGER DEFAULT 0
            )
        ''')
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS continuous_mode_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cycle_number INTEGER,
                start_time TIMESTAMP,
                end_time TIMESTAMP,
                timestamps_found INTEGER,
                new_timestamps INTEGER,
                duplicates_skipped INTEGER,
                processed_count INTEGER,
                status TEXT
            )
        ''')
        
        conn.commit()
        conn.close()
        
        print(f"{Colors.GREEN}✓ Databases initialized with connection pool{Colors.END}")
    
    def get_connection(self):
        """Get a database connection from the pool"""
        return self.connection_pool.get()
    
    def return_connection(self, conn):
        """Return a connection to the pool"""
        self.connection_pool.put(conn)
    
    def execute(self, query: str, params: tuple = (), fetch: bool = False):
        """Execute a query with automatic connection management"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute(query, params)
            
            if fetch:
                result = cursor.fetchall()
            else:
                conn.commit()
                result = cursor.lastrowid
            
            return result
        finally:
            self.return_connection(conn)
    
    def executemany(self, query: str, params_list: List[tuple]):
        """Execute many queries with automatic connection management"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.executemany(query, params_list)
            conn.commit()
            return cursor.rowcount
        finally:
            self.return_connection(conn)


# ============================================
# CENTRALIZED MARKET WORKER POOL
# ============================================

class MarketWorkerPool:
    """
    Centralized pool of market workers shared across all timestamps
    """
    
    def __init__(self, pool_size: int = 10, db_manager: DatabaseManager = None, 
                 monitoring: MonitoringSystem = None):
        self.pool_size = pool_size
        self.db = db_manager
        self.monitoring = monitoring
        
        # Worker management
        self.workers = []
        self.worker_status = {}
        self.worker_current_task = {}
        self.worker_stats = {}
        self.worker_queues = {}  # Per-worker task queues for priority
        
        # Task management
        self.task_queue = queue.PriorityQueue()
        self.active_tasks = {}
        self.completed_tasks = deque(maxlen=1000)
        self.failed_tasks = deque(maxlen=500)
        
        # Threading
        self.lock = threading.RLock()
        self.workers_available = threading.Condition(self.lock)
        self.shutdown_flag = threading.Event()
        
        # Statistics
        self.stats = {
            'tasks_submitted': 0,
            'tasks_completed': 0,
            'tasks_failed': 0,
            'tasks_retried': 0,
            'total_matches': 0,
            'total_odds': 0,
            'total_processing_time_ms': 0,
            'avg_wait_time_ms': 0,
            'peak_queue_size': 0,
            'workers_busy': 0,
            'workers_idle': 0,
            'workers_error': 0
        }
        
        # Initialize workers
        self._initialize_workers()
        
        # Start dispatcher thread
        self.dispatcher_thread = threading.Thread(target=self._dispatcher_loop, daemon=True)
        self.dispatcher_thread.start()
        
        # Start performance monitor
        self.perf_thread = threading.Thread(target=self._performance_monitor, daemon=True)
        self.perf_thread.start()
        
        print(f"{Colors.GREEN}✓ Market Worker Pool initialized with {pool_size} workers{Colors.END}")
    
    def _initialize_workers(self):
        """Create and initialize all workers"""
        for i in range(self.pool_size):
            worker_id = i + 1
            worker_thread = threading.Thread(
                target=self._worker_loop,
                args=(worker_id,),
                daemon=True,
                name=f"MarketWorker-{worker_id}"
            )
            self.workers.append(worker_thread)
            self.worker_status[worker_id] = WorkerStatus.IDLE
            self.worker_current_task[worker_id] = None
            self.worker_queues[worker_id] = queue.Queue()
            self.worker_stats[worker_id] = {
                'tasks_processed': 0,
                'total_duration_ms': 0,
                'matches_found': 0,
                'odds_saved': 0,
                'errors': 0,
                'last_active': None,
                'specialization': self._determine_specialization(worker_id)
            }
            worker_thread.start()
    
    def _determine_specialization(self, worker_id: int) -> str:
        """Assign specializations to workers for better efficiency"""
        if worker_id <= self.pool_size // 3:
            return "fast"  # Handle quick markets
        elif worker_id <= (self.pool_size * 2) // 3:
            return "balanced"  # Handle all markets
        else:
            return "reliable"  # Handle complex/important markets
    
    def _worker_loop(self, worker_id: int):
        """Main loop for each market worker"""
        while not self.shutdown_flag.is_set():
            task = None
            try:
                # Try to get a task from queue with timeout
                try:
                    # PriorityQueue returns (priority, timestamp, task)
                    _, _, task = self.task_queue.get(timeout=1)
                except queue.Empty:
                    # No tasks available, update status and continue
                    with self.lock:
                        if self.worker_status[worker_id] != WorkerStatus.IDLE:
                            self.worker_status[worker_id] = WorkerStatus.IDLE
                            self.worker_current_task[worker_id] = None
                    continue
                
                # Got a task, update status
                with self.lock:
                    self.worker_status[worker_id] = WorkerStatus.BUSY
                    self.worker_current_task[worker_id] = task
                    self.active_tasks[task.task_id] = (worker_id, task)
                    self.stats['workers_busy'] += 1
                
                # Process the task
                result = self._process_market_task(worker_id, task)
                
                # Handle result
                with self.lock:
                    if result.success:
                        self.stats['tasks_completed'] += 1
                        self.worker_stats[worker_id]['tasks_processed'] += 1
                        self.worker_stats[worker_id]['total_duration_ms'] += result.duration_ms
                        self.worker_stats[worker_id]['matches_found'] += result.matches_found
                        self.worker_stats[worker_id]['odds_saved'] += result.odds_saved
                        self.stats['total_matches'] += result.matches_found
                        self.stats['total_odds'] += result.odds_saved
                        self.stats['total_processing_time_ms'] += result.duration_ms
                        self.completed_tasks.append(result)
                        
                        if self.monitoring:
                            self.monitoring.update_metrics(
                                matches_found=result.matches_found,
                                odds_saved=result.odds_saved,
                                tasks_completed=1
                            )
                    else:
                        self.stats['tasks_failed'] += 1
                        self.worker_stats[worker_id]['errors'] += 1
                        self.failed_tasks.append(result)
                        
                        if self.monitoring:
                            self.monitoring.update_metrics(tasks_failed=1)
                            self.monitoring.add_alert('error', 
                                f"Task failed: {task.market['name']} - {result.error}")
                        
                        # Retry logic
                        if task.retry_count < task.max_retries:
                            task.retry_count += 1
                            self.stats['tasks_retried'] += 1
                            # Requeue with lower priority (higher number)
                            retry_priority = task.priority + 1
                            self.task_queue.put((-retry_priority, time.time(), task))
                    
                    self.worker_stats[worker_id]['last_active'] = datetime.now()
                    
                    # Clean up active task
                    del self.active_tasks[task.task_id]
                    
                    # Mark worker as idle
                    self.worker_status[worker_id] = WorkerStatus.IDLE
                    self.worker_current_task[worker_id] = None
                    self.stats['workers_busy'] -= 1
                    
            except Exception as e:
                # Handle worker-level errors
                with self.lock:
                    self.worker_status[worker_id] = WorkerStatus.ERROR
                    if task and task.task_id in self.active_tasks:
                        del self.active_tasks[task.task_id]
                    self.stats['workers_error'] += 1
                
                if self.monitoring:
                    self.monitoring.add_alert('critical', f"Worker {worker_id} crashed: {e}")
                
                log_error("market_worker", str(e), f"Worker {worker_id}")
                time.sleep(5)  # Prevent tight loop on error
    
    def _process_market_task(self, worker_id: int, task: MarketTask) -> TaskResult:
        """Execute a single market task"""
        start_time = time.time()
        task_id = task.task_id
        
        try:
            # Log task start
            if self.monitoring:
                self.monitoring.update_metrics(api_calls=1)
            
            # Check worker specialization and adjust if needed
            specialization = self.worker_stats[worker_id]['specialization']
            if specialization == "fast" and task.market.get('avg_time', 1) > 1.0:
                # Fast worker got a slow task, log but continue
                pass
            
            # Make API call
            formatted_ts = task.timestamp.replace(' ', '+')
            url = (f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&period={formatted_ts}"
                   f"&sub_type_id={task.market['id']}&level={LEVEL}&platform={PLATFORM}"
                   f"&view={VIEW}&auto=false&resource=virtuals")
            
            response = requests.get(url, headers=HEADERS, timeout=10)
            
            matches_found = 0
            odds_saved = 0
            
            if response.status_code == 200:
                data = response.json()
                
                # Save API response
                self._save_api_response(task, data, 200, worker_id, 
                                       int((time.time() - start_time) * 1000))
                
                # Save matches and odds
                matches = data.get('data', {}).get('matches', [])
                matches_found = len(matches)
                
                for match in matches:
                    self._save_match_data(match, task.batch_id, worker_id)
                    odds_saved += len(match.get('markets', []))
                
                success = True
                error = None
                
                if self.monitoring:
                    self.monitoring.update_metrics(api_success=1)
                
            else:
                success = False
                error = f"HTTP {response.status_code}"
                
                if self.monitoring:
                    self.monitoring.update_metrics(api_failed=1)
            
            duration_ms = int((time.time() - start_time) * 1000)
            
            # Save to market worker logs
            self._save_worker_log(worker_id, task, success, matches_found, 
                                  odds_saved, duration_ms, error)
            
            return TaskResult(
                task_id=task_id,
                worker_id=worker_id,
                timestamp=task.timestamp,
                market_id=task.market['id'],
                market_name=task.market['name'],
                success=success,
                matches_found=matches_found,
                odds_saved=odds_saved,
                duration_ms=duration_ms,
                error=error,
                retry_count=task.retry_count
            )
            
        except Exception as e:
            duration_ms = int((time.time() - start_time) * 1000)
            
            return TaskResult(
                task_id=task_id,
                worker_id=worker_id,
                timestamp=task.timestamp,
                market_id=task.market['id'],
                market_name=task.market['name'],
                success=False,
                matches_found=0,
                odds_saved=0,
                duration_ms=duration_ms,
                error=str(e),
                retry_count=task.retry_count
            )
    
    def _save_api_response(self, task: MarketTask, data: Dict, status_code: int, 
                          worker_id: int, duration_ms: int):
        """Save API response to database"""
        if not self.db:
            return
        
        try:
            query = '''
                INSERT OR REPLACE INTO api_responses
                (timestamp, market_id, request_url, response_json, fetched_at, 
                 status_code, match_count, worker_id, duration_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            '''
            
            matches = data.get('data', {}).get('matches', []) if data else []
            match_count = len(matches)
            
            self.db.execute(query, (
                task.timestamp,
                task.market['id'],
                f"{BASE_URL}?competition_id={COMPETITION_ID}&period={task.timestamp.replace(' ', '+')}&sub_type_id={task.market['id']}",
                json.dumps(data) if data else '{}',
                datetime.now().isoformat(),
                status_code,
                match_count,
                worker_id,
                duration_ms
            ))
        except Exception as e:
            log_error("save_api", str(e), f"{task.timestamp}_{task.market['id']}")
    
    def _save_match_data(self, match: Dict, batch_id: str, worker_id: int):
        """Save match data to database"""
        if not self.db:
            return
        
        try:
            parent_match_id = match.get('parent_match_id')
            if not parent_match_id:
                return
            
            # Determine match state
            state_info = self._determine_match_state(match)
            
            # Save match
            match_query = '''
                INSERT OR REPLACE INTO matches
                (parent_match_id, home_team, away_team, start_time, round_id, season_id,
                 match_status, match_status_type, has_markets, result, previous_score,
                 match_state, first_seen, last_updated)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, COALESCE(
                    (SELECT first_seen FROM matches WHERE parent_match_id = ?),
                    ?
                ), ?)
            '''
            
            self.db.execute(match_query, (
                parent_match_id,
                match.get('home_team'),
                match.get('away_team'),
                match.get('start_time'),
                match.get('round_id'),
                match.get('season_id'),
                str(match.get('status', '')),
                type(match.get('status')).__name__ if match.get('status') is not None else 'None',
                1 if state_info['has_markets'] else 0,
                match.get('result', ''),
                match.get('previous_score', '0'),
                state_info['state'],
                parent_match_id,
                datetime.now().isoformat(),
                datetime.now().isoformat()
            ))
            
            # Save odds
            markets = match.get('markets', [])
            odds_data = []
            
            for market in markets:
                market_id = market.get('sub_type_id')
                outcomes = market.get('outcomes', [])
                
                for outcome in outcomes:
                    outcome_name = outcome.get('outcome_name')
                    odd_value = outcome.get('odd_value')
                    
                    if outcome_name and odd_value:
                        odds_data.append((
                            parent_match_id, market_id, outcome_name, odd_value,
                            datetime.now().isoformat(), batch_id, worker_id
                        ))
            
            if odds_data:
                odds_query = '''
                    INSERT INTO odds
                    (parent_match_id, market_id, outcome_name, odd_value, fetched_at, batch_id, worker_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                '''
                self.db.executemany(odds_query, odds_data)
                
        except Exception as e:
            log_error("save_match", str(e), f"match: {match.get('parent_match_id')}")
    
    def _determine_match_state(self, match: Dict) -> Dict:
        """Determine the state of a match"""
        status = match.get('status')
        has_markets = 'markets' in match and len(match.get('markets', [])) > 0
        result = match.get('result')
        previous_score = match.get('previous_score', '0')
        
        match_state = "unknown"
        
        if has_markets:
            if result and result != "0:0":
                match_state = "live"
            else:
                match_state = "pre_match"
        
        if status is not None:
            status_str = str(status)
            if status_str == "0" and match_state == "unknown":
                match_state = "pre_match"
            elif status_str == "1" and match_state == "unknown":
                match_state = "live"
            elif status_str == "2":
                match_state = "halftime"
            elif status_str == "3":
                match_state = "finished"
        
        if result and result != "0:0" and match_state not in ["finished", "live"]:
            if previous_score != result:
                match_state = "live"
            else:
                match_state = "finished"
        
        if match_state == "unknown":
            match_state = "pre_match"
        
        return {
            "state": match_state,
            "has_markets": has_markets
        }
    
    def _save_worker_log(self, worker_id: int, task: MarketTask, success: bool,
                        matches: int, odds: int, duration: int, error: str = None):
        """Save worker log to database"""
        if not self.db:
            return
        
        try:
            query = '''
                INSERT INTO market_worker_logs
                (timestamp, market_id, worker_id, parent_timestamp_worker, 
                 start_time, end_time, duration_ms, status, matches_found, 
                 odds_saved, error_message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            '''
            
            self.db.execute(query, (
                task.timestamp,
                task.market['id'],
                worker_id,
                None,  # parent_timestamp_worker (could be added later)
                datetime.fromtimestamp(task.submitted_at).isoformat(),
                datetime.now().isoformat(),
                duration,
                'success' if success else 'failed',
                matches,
                odds,
                error
            ))
        except Exception as e:
            pass  # Don't let logging errors stop the process
    
    def submit_task(self, timestamp: str, market: Dict, batch_id: str, mode: str, 
                   seconds_remaining: int, priority_boost: int = 0) -> str:
        """
        Submit a market task to the pool
        Returns task_id for tracking
        """
        with self.lock:
            # Check if pool is shutting down
            if self.shutdown_flag.is_set():
                raise RuntimeError("Market worker pool is shutting down")
            
            # Calculate priority based on time remaining
            if seconds_remaining < 60:
                base_priority = TaskPriority.CRITICAL.value
            elif seconds_remaining < 300:
                base_priority = TaskPriority.HIGH.value
            elif seconds_remaining < 900:
                base_priority = TaskPriority.MEDIUM.value
            else:
                base_priority = TaskPriority.LOW.value
            
            # Adjust for market importance
            market_priority = market.get('priority', 3)
            final_priority = base_priority - priority_boost - (5 - market_priority)
            
            # Create task
            task_id = str(uuid.uuid4())[:8]
            task = MarketTask(
                task_id=task_id,
                timestamp=timestamp,
                market=market,
                batch_id=batch_id,
                mode=mode,
                submitted_at=time.time(),
                priority=final_priority,
                estimated_duration=market.get('avg_time', 1.0)
            )
            
            # Add to queue (PriorityQueue uses tuple (priority, timestamp, task))
            # Lower priority number = higher priority
            self.task_queue.put((final_priority, time.time(), task))
            
            # Update stats
            self.stats['tasks_submitted'] += 1
            current_queue_size = self.task_queue.qsize()
            if current_queue_size > self.stats['peak_queue_size']:
                self.stats['peak_queue_size'] = current_queue_size
            
            if self.monitoring:
                self.monitoring.update_metrics(tasks_submitted=1)
                if current_queue_size > self.monitoring.metrics['queue_peak']:
                    self.monitoring.set_metric('queue_peak', current_queue_size)
            
            # Notify waiting workers
            with self.workers_available:
                self.workers_available.notify()
            
            return task_id
    
    def _dispatcher_loop(self):
        """Monitor and manage the worker pool"""
        last_stats_time = 0
        
        while not self.shutdown_flag.is_set():
            time.sleep(2)  # Check every 2 seconds
            
            with self.lock:
                # Update worker counts
                busy = sum(1 for status in self.worker_status.values() 
                          if status == WorkerStatus.BUSY)
                idle = sum(1 for status in self.worker_status.values() 
                          if status == WorkerStatus.IDLE)
                error = sum(1 for status in self.worker_status.values() 
                           if status == WorkerStatus.ERROR)
                
                self.stats['workers_busy'] = busy
                self.stats['workers_idle'] = idle
                self.stats['workers_error'] = error
                
                # Calculate average wait time
                if self.stats['tasks_completed'] > 0:
                    avg_wait = self.stats['total_processing_time_ms'] / self.stats['tasks_completed']
                    self.stats['avg_wait_time_ms'] = avg_wait
                
                # Restart workers in error state
                current_time = time.time()
                if current_time - last_stats_time > 30:  # Every 30 seconds
                    for worker_id, status in list(self.worker_status.items()):
                        if status == WorkerStatus.ERROR:
                            if self.monitoring:
                                self.monitoring.add_alert('info', f"Restarting worker {worker_id}")
                            self.worker_status[worker_id] = WorkerStatus.IDLE
                            self.stats['workers_error'] -= 1
                    
                    # Log pool status
                    if self.monitoring:
                        self.monitoring.add_alert('info', 
                            f"Pool status: {busy} busy, {idle} idle, {error} error, "
                            f"Queue: {self.task_queue.qsize()}")
                    
                    last_stats_time = current_time
    
    def _performance_monitor(self):
        """Monitor and record system performance"""
        while not self.shutdown_flag.is_set():
            time.sleep(10)
            
            if self.db:
                try:
                    # Record system performance
                    process = psutil.Process()
                    memory_usage = process.memory_info().rss / 1024 / 1024  # MB
                    cpu_percent = process.cpu_percent()
                    
                    with self.lock:
                        query = '''
                            INSERT INTO system_performance
                            (snapshot_time, active_timestamp_workers, active_market_workers,
                             queue_depth, memory_usage_mb, cpu_percent, api_calls_per_second)
                            VALUES (?, ?, ?, ?, ?, ?, ?)
                        '''
                        
                        self.db.execute(query, (
                            datetime.now().isoformat(),
                            self.stats['workers_busy'],
                            self.stats['workers_busy'],
                            self.task_queue.qsize(),
                            memory_usage,
                            cpu_percent,
                            self.monitoring.get_rates()['current_rate'] if self.monitoring else 0
                        ))
                except Exception as e:
                    pass  # Non-critical, continue
    
    def get_status(self) -> Dict:
        """Get current pool status"""
        with self.lock:
            workers = {}
            for wid in range(1, self.pool_size + 1):
                workers[wid] = {
                    'status': self.worker_status.get(wid, WorkerStatus.UNKNOWN).value,
                    'current_task': self.worker_current_task[wid].market['name'] 
                                   if self.worker_current_task[wid] else None,
                    'tasks_completed': self.worker_stats[wid]['tasks_processed'],
                    'matches_found': self.worker_stats[wid]['matches_found'],
                    'specialization': self.worker_stats[wid]['specialization']
                }
            
            return {
                'workers': workers,
                'stats': self.stats.copy(),
                'queue_size': self.task_queue.qsize(),
                'active_tasks': len(self.active_tasks)
            }
    
    def shutdown(self):
        """Gracefully shutdown the worker pool"""
        print(f"{Colors.YELLOW}Shutting down market worker pool...{Colors.END}")
        self.shutdown_flag.set()
        
        # Wait for workers to finish current tasks
        for worker in self.workers:
            worker.join(timeout=5)
        
        print(f"{Colors.GREEN}✓ Market worker pool shut down{Colors.END}")


# ============================================
# ENHANCED TIMESTAMP WORKER
# ============================================

class TimestampWorker:
    """
    Worker that manages a single timestamp and submits tasks to market pool
    """
    
    def __init__(self, timestamp_id: int, timestamp_data: Dict, 
                 market_pool: MarketWorkerPool, db_manager: DatabaseManager,
                 monitoring: MonitoringSystem):
        self.timestamp_id = timestamp_id
        self.timestamp = timestamp_data['timestamp']
        self.pre_match_count = timestamp_data.get('pre_match_count', 0)
        self.seconds_remaining = timestamp_data.get('seconds_remaining', 0)
        self.batch_id = timestamp_data.get('batch_id')
        self.mode = timestamp_data.get('mode')
        self.market_pool = market_pool
        self.db = db_manager
        self.monitoring = monitoring
        
        # Task tracking
        self.task_ids = []
        self.results = []
        self.completed_markets = 0
        self.failed_markets = 0
        self.market_tasks = {}
        
        # Statistics
        self.stats = TimestampProgress(
            timestamp=self.timestamp,
            total_markets=len(ALL_MARKETS),
            start_time=datetime.now(),
            status='running',
            worker_id=timestamp_id
        )
    
    def run(self):
        """Submit all markets to the central pool"""
        print(f"\n{Colors.BOLD}{Colors.GREEN}📅 TimestampWorker {self.timestamp_id} STARTED: "
              f"{self.timestamp} - submitting {len(ALL_MARKETS)} markets to central pool{Colors.END}")
        
        # Update database
        self._update_timestamp_status('processing')
        
        # Submit each market to the central pool
        for i, market in enumerate(ALL_MARKETS):
            # Check timer before submitting each market
            if i > 0 and i % 5 == 0:
                should_continue, remaining, _ = self._check_timer()
                if not should_continue:
                    print(f"{Colors.YELLOW}    ⏰ TimestampWorker {self.timestamp_id} stopping "
                          f"early - timer expired ({remaining}s left){Colors.END}")
                    if self.monitoring:
                        self.monitoring.add_alert('warning', 
                            f"Timestamp {self.timestamp} stopped early - timer expired")
                    break
            
            # Calculate priority boost based on market importance
            priority_boost = 1 if market.get('priority', 3) <= 2 else 0
            
            # Submit to central pool
            task_id = self.market_pool.submit_task(
                timestamp=self.timestamp,
                market=market,
                batch_id=self.batch_id,
                mode=self.mode,
                seconds_remaining=self.seconds_remaining,
                priority_boost=priority_boost
            )
            
            self.task_ids.append(task_id)
            self.market_tasks[task_id] = {
                'market': market['name'],
                'submitted_at': time.time(),
                'completed': False,
                'success': None
            }
            
            # Small delay to prevent overwhelming the queue
            time.sleep(0.05)
        
        # We don't wait here - the market pool handles execution
        # Just update final status
        self.stats.end_time = datetime.now()
        self.stats.status = 'submitted'
        
        self._update_timestamp_status('submitted')
        
        duration = (self.stats.end_time - self.stats.start_time).total_seconds()
        print(f"{Colors.BLUE}📅 TimestampWorker {self.timestamp_id} SUBMITTED: "
              f"{len(self.task_ids)} markets to pool in {duration:.1f}s{Colors.END}")
        
        return self.stats
    
    def _check_timer(self) -> Tuple[bool, int, str]:
        """Check if timestamp still has enough time"""
        try:
            match_time = datetime.strptime(self.timestamp, "%Y-%m-%d %H:%M:%S")
            now = datetime.now()
            
            seconds_remaining = (match_time - now).total_seconds()
            
            if seconds_remaining < 0:
                return False, int(seconds_remaining), "expired"
            
            should_process = seconds_remaining >= MIN_TIME_REMAINING
            return should_process, int(seconds_remaining), "ok"
            
        except Exception as e:
            return False, 0, f"error: {e}"
    
    def _update_timestamp_status(self, status: str):
        """Update timestamp status in database"""
        if not self.db:
            return
        
        try:
            query = '''
                UPDATE timestamps 
                SET processing_status = ?,
                    worker_id = ?,
                    last_seen = ?
                WHERE timestamp = ?
            '''
            
            self.db.execute(query, (
                status,
                self.timestamp_id,
                datetime.now().isoformat(),
                self.timestamp
            ))
        except Exception as e:
            log_error("timestamp_update", str(e), self.timestamp)
    
    def update_progress(self, task_id: str, success: bool, matches: int, odds: int):
        """Update progress when a task completes"""
        if task_id in self.market_tasks:
            self.market_tasks[task_id]['completed'] = True
            self.market_tasks[task_id]['success'] = success
            
            if success:
                self.completed_markets += 1
                self.stats.completed_markets = self.completed_markets
                self.stats.total_matches += matches
                self.stats.total_odds += odds
            else:
                self.failed_markets += 1
                self.stats.failed_markets = self.failed_markets
    
    def get_progress(self) -> Dict:
        """Get current progress"""
        return {
            'timestamp_id': self.timestamp_id,
            'timestamp': self.timestamp,
            'total_markets': self.stats.total_markets,
            'completed_markets': self.completed_markets,
            'failed_markets': self.failed_markets,
            'progress_pct': (self.completed_markets / self.stats.total_markets) * 100 
                           if self.stats.total_markets > 0 else 0,
            'total_matches': self.stats.total_matches,
            'total_odds': self.stats.total_odds,
            'elapsed': (datetime.now() - self.stats.start_time).total_seconds(),
            'status': self.stats.status
        }


# ============================================
# UNIFIED WORKER MANAGER
# ============================================

class UnifiedWorkerManager:
    """
    Top-level manager that coordinates everything
    """
    
    def __init__(self, max_timestamp_workers: int = 4, market_pool_size: int = 15,
                 db_manager: DatabaseManager = None, monitoring: MonitoringSystem = None):
        self.max_timestamp_workers = max_timestamp_workers
        self.market_pool_size = market_pool_size
        self.db = db_manager
        self.monitoring = monitoring
        
        # Initialize central market pool FIRST
        self.market_pool = MarketWorkerPool(
            pool_size=market_pool_size,
            db_manager=db_manager,
            monitoring=monitoring
        )
        
        # Timestamp worker management
        self.timestamp_executor = ThreadPoolExecutor(
            max_workers=max_timestamp_workers,
            thread_name_prefix="TimestampWkr"
        )
        self.timestamp_futures = {}
        self.timestamp_workers = {}
        self.timestamp_progress = {}
        
        # Task result tracking
        self.result_queue = queue.Queue()
        self.result_processor = threading.Thread(target=self._process_results, daemon=True)
        self.result_processor.start()
        
        # System-wide stats
        self.system_stats = {
            'total_timestamps': 0,
            'active_timestamps': 0,
            'completed_timestamps': 0,
            'failed_timestamps': 0,
            'total_matches': 0,
            'total_odds': 0,
            'start_time': datetime.now(),
            'mode': 'unknown'
        }
        
        print(f"{Colors.GREEN}✓ Unified Worker Manager initialized:{Colors.END}")
        print(f"  • {max_timestamp_workers} timestamp workers")
        print(f"  • {market_pool_size} shared market workers in central pool")
    
    def submit_timestamp(self, timestamp_data: Dict) -> Future:
        """Submit a timestamp for processing"""
        timestamp_id = len(self.timestamp_futures) + 1
        
        # Create timestamp worker
        timestamp_worker = TimestampWorker(
            timestamp_id=timestamp_id,
            timestamp_data=timestamp_data,
            market_pool=self.market_pool,
            db_manager=self.db,
            monitoring=self.monitoring
        )
        
        self.timestamp_workers[timestamp_id] = timestamp_worker
        self.timestamp_progress[timestamp_id] = timestamp_worker.get_progress()
        
        # Submit to executor
        future = self.timestamp_executor.submit(timestamp_worker.run)
        
        self.timestamp_futures[future] = {
            'timestamp_id': timestamp_id,
            'timestamp': timestamp_data['timestamp'],
            'start_time': datetime.now(),
            'worker': timestamp_worker
        }
        
        self.system_stats['total_timestamps'] += 1
        self.system_stats['active_timestamps'] += 1
        
        if self.monitoring:
            self.monitoring.add_alert('info', 
                f"Submitted timestamp {timestamp_data['timestamp']} to worker {timestamp_id}")
        
        return future
    
    def report_task_result(self, result: TaskResult):
        """Queue a task result for processing"""
        self.result_queue.put(result)
    
    def _process_results(self):
        """Process task results from the queue"""
        while True:
            try:
                result = self.result_queue.get(timeout=1)
                
                # Update timestamp progress
                for worker in self.timestamp_workers.values():
                    if worker.timestamp == result.timestamp:
                        worker.update_progress(
                            result.task_id,
                            result.success,
                            result.matches_found,
                            result.odds_saved
                        )
                        
                        # Update system stats
                        if result.success:
                            self.system_stats['total_matches'] += result.matches_found
                            self.system_stats['total_odds'] += result.odds_saved
                        
                        # Update progress cache
                        self.timestamp_progress[worker.timestamp_id] = worker.get_progress()
                        break
                
            except queue.Empty:
                continue
            except Exception as e:
                log_error("result_processing", str(e))
    
    def get_system_status(self) -> Dict:
        """Get comprehensive system status"""
        # Clean up completed futures
        self._cleanup_completed()
        
        # Get market pool stats
        market_stats = self.market_pool.get_status()
        
        # Get timestamp worker status
        timestamp_status = {}
        for tid, worker in self.timestamp_workers.items():
            progress = self.timestamp_progress.get(tid, {})
            timestamp_status[tid] = {
                'status': progress.get('status', 'unknown'),
                'current_timestamp': progress.get('timestamp', ''),
                'progress': progress.get('progress_pct', 0),
                'completed': progress.get('completed_markets', 0),
                'total': progress.get('total_markets', 0),
                'matches': progress.get('total_matches', 0),
                'odds': progress.get('total_odds', 0)
            }
        
        # Queue info
        queue_info = {
            'size': market_stats.get('queue_size', 0),
            'capacity': 100,  # Configurable
            'active_tasks': market_stats.get('active_tasks', 0)
        }
        
        return {
            'timestamp_workers': timestamp_status,
            'market_pool': market_stats.get('workers', {}),
            'queue': queue_info,
            'system': self.system_stats.copy(),
            'active_workers': self.system_stats['active_timestamps'],
            'mode': self.system_stats['mode']
        }
    
    def _cleanup_completed(self):
        """Remove completed timestamp workers"""
        completed = [f for f in self.timestamp_futures if f.done()]
        for f in completed:
            info = self.timestamp_futures[f]
            try:
                result = f.result(timeout=0)
                if result:
                    self.system_stats['completed_timestamps'] += 1
                    
                    if self.monitoring:
                        self.monitoring.add_alert('info', 
                            f"Timestamp {info['timestamp']} completed")
                
            except Exception as e:
                self.system_stats['failed_timestamps'] += 1
                log_error("timestamp_worker", str(e), info['timestamp'])
                
                if self.monitoring:
                    self.monitoring.add_alert('error', 
                        f"Timestamp {info['timestamp']} failed: {e}")
            
            finally:
                del self.timestamp_futures[f]
                if info['timestamp_id'] in self.timestamp_workers:
                    del self.timestamp_workers[info['timestamp_id']]
                if info['timestamp_id'] in self.timestamp_progress:
                    del self.timestamp_progress[info['timestamp_id']]
                
                self.system_stats['active_timestamps'] -= 1
    
    def set_mode(self, mode: str):
        """Set the operating mode"""
        self.system_stats['mode'] = mode
    
    def shutdown(self):
        """Graceful shutdown of entire system"""
        print(f"{Colors.YELLOW}Shutting down unified worker manager...{Colors.END}")
        
        # Shutdown timestamp workers first (they'll stop submitting tasks)
        self.timestamp_executor.shutdown(wait=True)
        
        # Then shutdown market pool
        self.market_pool.shutdown()
        
        print(f"{Colors.GREEN}✓ Unified worker manager shut down{Colors.END}")


# ============================================
# CORE FUNCTIONS
# ============================================

def log_error(error_type: str, error_message: str, context: str = "", worker_id: int = None):
    """Log an error to tracking database"""
    try:
        conn = sqlite3.connect('process_tracking.db')
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO errors (timestamp, error_type, error_message, context, worker_id)
            VALUES (?, ?, ?, ?, ?)
        ''', (datetime.now().isoformat(), error_type, error_message, context, worker_id))
        conn.commit()
        conn.close()
    except:
        pass


def discover_timestamps() -> List[Dict]:
    """Discover available timestamps from API"""
    url = f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&level=3&platform={PLATFORM}&view={VIEW}&resource=virtuals"
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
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
        
        return timestamps
        
    except Exception as e:
        log_error("discovery", str(e))
        return []


def filter_new_timestamps(timestamps: List[Dict], hours_back: int = 24) -> Tuple[List[Dict], int]:
    """Filter out timestamps that have already been collected"""
    try:
        conn = sqlite3.connect('odibets_data.db')
        cursor = conn.cursor()
        
        cutoff_time = (datetime.now() - timedelta(hours=hours_back)).isoformat()
        
        cursor.execute('''
            SELECT DISTINCT timestamp 
            FROM timestamps 
            WHERE processing_status = 'completed' 
            AND processing_completed > ?
        ''', (cutoff_time,))
        
        collected = {row[0] for row in cursor.fetchall()}
        conn.close()
        
        new_timestamps = []
        duplicate_count = 0
        
        for ts in timestamps:
            if ts['timestamp'] in collected:
                duplicate_count += 1
            else:
                new_timestamps.append(ts)
        
        return new_timestamps, duplicate_count
        
    except Exception as e:
        log_error("filter", str(e))
        return timestamps, 0


def validate_timestamp(timestamp: str) -> Dict:
    """Validate a timestamp and return match counts"""
    formatted_ts = timestamp.replace(' ', '+')
    url = (f"{BASE_URL}?competition_id={COMPETITION_ID}&tab=&period={formatted_ts}"
           f"&level=4&platform={PLATFORM}&view={VIEW}&auto=false&resource=virtuals")
    
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        
        if response.status_code != 200:
            return {'is_valid': False, 'error': f"HTTP {response.status_code}"}
        
        data = response.json()
        matches = data.get('data', {}).get('matches', [])
        
        # Analyze matches
        pre_match_count = 0
        live_count = 0
        finished_count = 0
        unknown_count = 0
        
        for match in matches:
            status = match.get('status')
            has_markets = 'markets' in match and len(match.get('markets', [])) > 0
            result = match.get('result')
            
            if has_markets and result == "0:0":
                pre_match_count += 1
            elif has_markets and result != "0:0":
                live_count += 1
            elif status == 3:
                finished_count += 1
            else:
                unknown_count += 1
        
        # Calculate seconds remaining
        try:
            match_time = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
            seconds_remaining = (match_time - datetime.now()).total_seconds()
        except:
            seconds_remaining = 0
        
        return {
            'is_valid': pre_match_count > 0,
            'pre_match_count': pre_match_count,
            'live_count': live_count,
            'finished_count': finished_count,
            'unknown_count': unknown_count,
            'total_matches': len(matches),
            'seconds_remaining': int(seconds_remaining),
            'message': f"Pre-match: {pre_match_count}, Live: {live_count}, Finished: {finished_count}"
        }
        
    except Exception as e:
        return {'is_valid': False, 'error': str(e)}


def save_initial_timestamps(timestamps: List[Dict], db: DatabaseManager):
    """Save initial timestamp records to database"""
    now = datetime.now().isoformat()
    
    for ts in timestamps:
        query = '''
            INSERT OR IGNORE INTO timestamps 
            (timestamp, round_id, round_number, season_id, first_seen, last_seen, processing_status)
            VALUES (?, ?, ?, ?, ?, ?, 'pending')
        '''
        db.execute(query, (
            ts['timestamp'], 
            ts['round_id'], 
            ts['round_number'], 
            ts['season_id'], 
            now, 
            now
        ))


def create_batch(batch_id: str, session_id: str, timestamps: List[str], 
                markets: List[str], mode: str, db: DatabaseManager) -> bool:
    """Create a new batch in database"""
    try:
        query = '''
            INSERT INTO batches 
            (id, session_id, created_at, timestamp_count, market_count, 
             total_tasks, status, mode)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        '''
        
        db.execute(query, (
            batch_id, 
            session_id, 
            datetime.now().isoformat(), 
            len(timestamps), 
            len(markets), 
            len(timestamps) * len(markets), 
            'active', 
            mode
        ))
        
        return True
    except Exception as e:
        log_error("batch_creation", str(e), f"batch_id: {batch_id}")
        return False


# ============================================
# SCANNING MODES
# ============================================

def run_single_mode(manager: UnifiedWorkerManager, monitoring: MonitoringSystem):
    """Run a single scan cycle"""
    print(f"\n{Colors.BOLD}{Colors.HEADER}{'='*70}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   SINGLE MODE SCAN - IMMEDIATE PROCESSING{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*70}{Colors.END}")
    
    manager.set_mode('single')
    session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    batch_id = f"single_{session_id}"
    
    monitoring.add_alert('info', f"Starting single mode scan - Batch: {batch_id}")
    
    # Step 1: Discover timestamps
    print(f"\n{Colors.BOLD}{Colors.BLUE}📅 Discovering timestamps...{Colors.END}")
    all_timestamps = discover_timestamps()
    
    if not all_timestamps:
        print(f"{Colors.RED}❌ No timestamps found{Colors.END}")
        monitoring.add_alert('error', "No timestamps found")
        return
    
    print(f"{Colors.GREEN}✓ Found {len(all_timestamps)} timestamps{Colors.END}")
    
    # Step 2: Filter out duplicates
    print(f"\n{Colors.BOLD}{Colors.BLUE}🔍 Checking for duplicates...{Colors.END}")
    new_timestamps, duplicate_count = filter_new_timestamps(all_timestamps)
    
    print(f"{Colors.GREEN}✓ New timestamps: {len(new_timestamps)}{Colors.END}")
    if duplicate_count > 0:
        print(f"{Colors.YELLOW}✓ Duplicates skipped: {duplicate_count}{Colors.END}")
        monitoring.add_alert('info', f"Skipped {duplicate_count} duplicate timestamps")
    
    if not new_timestamps:
        print(f"{Colors.YELLOW}⚠ No new timestamps to process{Colors.END}")
        monitoring.add_alert('warning', "No new timestamps to process")
        return
    
    # Step 3: Save initial records
    save_initial_timestamps(new_timestamps, manager.db)
    
    # Step 4: Create batch
    create_batch(batch_id, session_id, [ts['timestamp'] for ts in new_timestamps],
                [m['id'] for m in ALL_MARKETS], "single", manager.db)
    
    # Step 5: Process each timestamp
    print(f"\n{Colors.BOLD}{Colors.BLUE}🔍 Validating and submitting timestamps...{Colors.END}")
    
    valid_count = 0
    for i, ts in enumerate(new_timestamps):
        print(f"{Colors.BLUE}  [{i+1}/{len(new_timestamps)}]{Colors.END}", end="")
        
        # Validate
        validation = validate_timestamp(ts['timestamp'])
        
        if validation['is_valid']:
            print(f"\r{Colors.GREEN}  ✓ Valid: {ts['timestamp']} - {validation['message']}{Colors.END}")
            
            # Check timer
            if validation['seconds_remaining'] < MIN_TIME_REMAINING:
                print(f"{Colors.YELLOW}     ⏰ Skipping - only {validation['seconds_remaining']}s left{Colors.END}")
                monitoring.add_alert('warning', 
                    f"Skipped {ts['timestamp']} - {validation['seconds_remaining']}s left")
                continue
            
            # Submit to manager
            timestamp_data = {
                'timestamp': ts['timestamp'],
                'pre_match_count': validation['pre_match_count'],
                'seconds_remaining': validation['seconds_remaining'],
                'batch_id': batch_id,
                'mode': 'single'
            }
            
            manager.submit_timestamp(timestamp_data)
            valid_count += 1
            
        else:
            print(f"\r{Colors.RED}  ✗ Invalid: {ts['timestamp']} - {validation.get('error', 'No matches')}{Colors.END}")
        
        time.sleep(0.5)
    
    print(f"\n{Colors.GREEN}✓ Submitted {valid_count} timestamps for processing{Colors.END}")
    monitoring.add_alert('info', f"Submitted {valid_count} timestamps")
    
    return valid_count


def run_continuous_mode(manager: UnifiedWorkerManager, monitoring: MonitoringSystem):
    """Run continuous scanning mode"""
    print(f"\n{Colors.BOLD}{Colors.HEADER}{'='*70}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}   CONTINUOUS MODE SCAN{Colors.END}")
    print(f"{Colors.BOLD}{Colors.HEADER}{'='*70}{Colors.END}")
    
    manager.set_mode('continuous')
    session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    cycle_count = 0
    consecutive_empty_scans = 0
    
    monitoring.add_alert('info', f"Starting continuous mode - Session: {session_id}")
    
    try:
        while True:
            cycle_count += 1
            batch_id = f"cont_{session_id}_cycle{cycle_count}"
            
            print(f"\n{Colors.BOLD}{Colors.BLUE}{'='*70}{Colors.END}")
            print(f"{Colors.BOLD}{Colors.BLUE}   CYCLE {cycle_count} STARTING{Colors.END}")
            print(f"{Colors.BOLD}{Colors.BLUE}{'='*70}{Colors.END}")
            
            # Discover timestamps
            all_timestamps = discover_timestamps()
            
            if not all_timestamps:
                print(f"{Colors.YELLOW}⚠ No timestamps found in this cycle{Colors.END}")
                consecutive_empty_scans += 1
                
                if consecutive_empty_scans >= MAX_CONSECUTIVE_EMPTY_SCANS:
                    print(f"{Colors.RED}❌ {MAX_CONSECUTIVE_EMPTY_SCANS} consecutive empty scans. Stopping.{Colors.END}")
                    monitoring.add_alert('critical', f"Stopping after {consecutive_empty_scans} empty cycles")
                    break
                
                time.sleep(CONTINUOUS_SCAN_INTERVAL)
                continue
            
            # Filter duplicates
            new_timestamps, duplicate_count = filter_new_timestamps(all_timestamps)
            
            print(f"{Colors.GREEN}✓ Found {len(all_timestamps)} timestamps ({len(new_timestamps)} new, {duplicate_count} duplicates){Colors.END}")
            
            if not new_timestamps:
                print(f"{Colors.YELLOW}⚠ No new timestamps in this cycle{Colors.END}")
                consecutive_empty_scans += 1
                
                if consecutive_empty_scans >= MAX_CONSECUTIVE_EMPTY_SCANS:
                    print(f"{Colors.RED}❌ {MAX_CONSECUTIVE_EMPTY_SCANS} consecutive cycles with no new data. Stopping.{Colors.END}")
                    monitoring.add_alert('critical', f"Stopping after {consecutive_empty_scans} empty cycles")
                    break
                
                time.sleep(CONTINUOUS_SCAN_INTERVAL)
                continue
            
            # Reset counter
            consecutive_empty_scans = 0
            
            # Save records
            save_initial_timestamps(new_timestamps, manager.db)
            
            # Create batch
            create_batch(batch_id, session_id, [ts['timestamp'] for ts in new_timestamps],
                        [m['id'] for m in ALL_MARKETS], "continuous", manager.db)
            
            # Process timestamps
            valid_count = 0
            for ts in new_timestamps:
                validation = validate_timestamp(ts['timestamp'])
                
                if validation['is_valid'] and validation['seconds_remaining'] >= MIN_TIME_REMAINING:
                    timestamp_data = {
                        'timestamp': ts['timestamp'],
                        'pre_match_count': validation['pre_match_count'],
                        'seconds_remaining': validation['seconds_remaining'],
                        'batch_id': batch_id,
                        'mode': 'continuous'
                    }
                    
                    manager.submit_timestamp(timestamp_data)
                    valid_count += 1
            
            print(f"{Colors.GREEN}✓ Cycle {cycle_count} submitted {valid_count} timestamps{Colors.END}")
            monitoring.add_alert('info', f"Cycle {cycle_count}: {valid_count} timestamps")
            
            print(f"\n{Colors.YELLOW}⏳ Waiting {CONTINUOUS_SCAN_INTERVAL} seconds until next cycle...{Colors.END}")
            time.sleep(CONTINUOUS_SCAN_INTERVAL)
            
    except KeyboardInterrupt:
        print(f"\n\n{Colors.YELLOW}🛑 Continuous mode stopped by user{Colors.END}")
        monitoring.add_alert('info', "Continuous mode stopped by user")
    except Exception as e:
        print(f"\n{Colors.RED}❌ Continuous mode error: {e}{Colors.END}")
        monitoring.add_alert('error', f"Continuous mode error: {e}")


# ============================================
# DASHBOARD DISPLAY
# ============================================

def run_with_dashboard(use_rich: bool = True):
    """Run the scanner with live dashboard"""
    
    # Initialize components
    db_manager = DatabaseManager(max_connections=20)
    monitoring = MonitoringSystem(use_rich=use_rich)
    
    manager = UnifiedWorkerManager(
        max_timestamp_workers=MAX_TIMESTAMP_WORKERS,
        market_pool_size=MARKET_POOL_SIZE,
        db_manager=db_manager,
        monitoring=monitoring
    )
    
    # Parse command line arguments
    parser = argparse.ArgumentParser(description='ODIBETS Ultimate Scanner')
    parser.add_argument('--mode', choices=['single', 'continuous'], default='single',
                       help='Scanning mode (default: single)')
    parser.add_argument('--no-rich', action='store_true',
                       help='Disable rich formatting for basic terminals')
    args = parser.parse_args()
    
    use_rich = not args.no_rich
    
    # Start in selected mode
    if args.mode == 'continuous':
        # Run continuous in background thread
        scan_thread = threading.Thread(target=run_continuous_mode, 
                                      args=(manager, monitoring), 
                                      daemon=True)
        scan_thread.start()
    else:
        # Run single mode once
        run_single_mode(manager, monitoring)
    
    # Live dashboard
    if use_rich and monitoring.use_rich:
        try:
            with Live(monitoring.format_dashboard(manager.get_system_status()), 
                     refresh_per_second=1, screen=True) as live:
                while True:
                    time.sleep(REFRESH_INTERVAL)
                    live.update(monitoring.format_dashboard(manager.get_system_status()))
                    
                    # Check if single mode is done
                    if args.mode == 'single' and manager.system_stats['active_timestamps'] == 0:
                        # Wait a bit for final updates
                        time.sleep(3)
                        break
        except KeyboardInterrupt:
            print(f"\n{Colors.YELLOW}🛑 Shutting down...{Colors.END}")
    else:
        # Simple terminal output
        try:
            while True:
                os.system('clear' if os.name == 'posix' else 'cls')
                print(monitoring.format_dashboard(manager.get_system_status()))
                time.sleep(REFRESH_INTERVAL)
                
                if args.mode == 'single' and manager.system_stats['active_timestamps'] == 0:
                    time.sleep(3)
                    break
        except KeyboardInterrupt:
            print(f"\n{Colors.YELLOW}🛑 Shutting down...{Colors.END}")
    
    # Clean shutdown
    manager.shutdown()
    
    # Final summary
    metrics = monitoring.get_metrics()
    print(f"\n{Colors.BOLD}{Colors.GREEN}{'='*70}{Colors.END}")
    print(f"{Colors.BOLD}{Colors.GREEN}   SCAN COMPLETE - FINAL STATISTICS{Colors.END}")
    print(f"{Colors.BOLD}{Colors.GREEN}{'='*70}{Colors.END}")
    print(f"\n{Colors.BOLD}📊 Summary:{Colors.END}")
    print(f"  • API Calls: {metrics['api_calls']} (Success: {metrics['api_success']}, Failed: {metrics['api_failed']})")
    print(f"  • Success Rate: {(metrics['api_success']/max(metrics['api_calls'],1)*100):.1f}%")
    print(f"  • Matches Found: {metrics['matches_found']}")
    print(f"  • Odds Saved: {metrics['odds_saved']}")
    print(f"  • Tasks Completed: {metrics['tasks_completed']}")
    print(f"  • Tasks Failed: {metrics['tasks_failed']}")
    print(f"  • Tasks Retried: {metrics['tasks_retried']}")
    print(f"  • Total Time: {datetime.now() - metrics['start_time']}")


# ============================================
# MAIN ENTRY POINT
# ============================================

if __name__ == "__main__":
    run_with_dashboard()