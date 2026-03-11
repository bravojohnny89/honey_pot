#!/usr/bin/env python3
"""
ODIBETS ULTIMATE SCANNER v6.0 - GUI EDITION
Enterprise-grade GUI application with real-time monitoring
"""

import sys
import os
import json
import time
import threading
import queue
import sqlite3
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional, Tuple
from dataclasses import dataclass
from enum import Enum
import requests
import uuid

# PyQt5 imports
from PyQt5.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QPushButton, QLabel, QTableWidget, QTableWidgetItem, QTabWidget,
    QGroupBox, QGridLayout, QProgressBar, QTextEdit, QSpinBox,
    QComboBox, QCheckBox, QSplitter, QFrame, QHeaderView, QMessageBox,
    QSystemTrayIcon, QMenu, QStyle, QSlider, QDoubleSpinBox, QLineEdit,
    QScrollArea, QStatusBar, QToolBar, QAction, QFileDialog
)
from PyQt5.QtCore import (
    Qt, QThread, pyqtSignal, QTimer, QDateTime, QSize, QPoint, QRect
)
from PyQt5.QtGui import (
    QFont, QColor, QPalette, QBrush, QPen, QPainter, QLinearGradient,
    QIcon, QPixmap, QCursor
)
from PyQt5.QtChart import (
    QChart, QChartView, QLineSeries, QValueAxis, QDateTimeAxis,
    QBarSeries, QBarSet, QBarCategoryAxis, QPieSeries, QPieSlice
)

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

ALL_MARKETS = [
    {"id": "1X2", "name": "Match Winner", "priority": 1, "category": "main"},
    {"id": "DC", "name": "Double Chance", "priority": 2, "category": "main"},
    {"id": "GG", "name": "Both Teams to Score", "priority": 2, "category": "main"},
    {"id": "TG15", "name": "Over/Under 1.5", "priority": 3, "category": "goals"},
    {"id": "TG25", "name": "Over/Under 2.5", "priority": 3, "category": "goals"},
    {"id": "TG35", "name": "Over/Under 3.5", "priority": 3, "category": "goals"},
    {"id": "CS", "name": "Correct Score", "priority": 4, "category": "special"},
    {"id": "HS", "name": "Half-Time Result", "priority": 4, "category": "halftime"},
    {"id": "H1X2", "name": "Half-Time Result (alt)", "priority": 4, "category": "halftime"},
    {"id": "DR", "name": "Half-Time/Full-Time", "priority": 5, "category": "special"},
    {"id": "FTS", "name": "First Team to Score", "priority": 5, "category": "special"},
    {"id": "HX1", "name": "Handicap -1", "priority": 4, "category": "handicap"},
    {"id": "HX2", "name": "Handicap -2", "priority": 4, "category": "handicap"},
    {"id": "MG", "name": "Multi-Goals", "priority": 5, "category": "special"},
    {"id": "TG", "name": "Total Goals", "priority": 3, "category": "goals"},
    {"id": "TGOE", "name": "Total Goals Odd/Even", "priority": 4, "category": "special"},
    {"id": "1X2OU15", "name": "1X2 + Over/Under 1.5", "priority": 5, "category": "combo"},
    {"id": "1X2OU25", "name": "1X2 + Over/Under 2.5", "priority": 5, "category": "combo"},
    {"id": "T1G", "name": "Team 1 Goal/No Goal", "priority": 4, "category": "team"},
    {"id": "T2G", "name": "Team 2 Goal/No Goal", "priority": 4, "category": "team"},
    {"id": "TFG", "name": "Time of First Goal", "priority": 5, "category": "special"}
]

# ============================================
# ENUMS AND DATA CLASSES
# ============================================

class WorkerStatus(Enum):
    IDLE = "idle"
    BUSY = "busy"
    ERROR = "error"
    STOPPED = "stopped"

class TaskPriority(Enum):
    CRITICAL = 1
    HIGH = 2
    MEDIUM = 3
    LOW = 4
    BACKGROUND = 5

@dataclass
class MarketTask:
    task_id: str
    timestamp: str
    market: Dict
    batch_id: str
    mode: str
    submitted_at: float
    priority: int
    retry_count: int = 0

@dataclass
class TaskResult:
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

# ============================================
# WORKER THREADS (Background Processing)
# ============================================

class MarketWorkerThread(QThread):
    """Worker thread for processing market tasks"""
    
    task_completed = pyqtSignal(object)
    worker_status = pyqtSignal(int, str)
    
    def __init__(self, worker_id: int, task_queue: queue.Queue):
        super().__init__()
        self.worker_id = worker_id
        self.task_queue = task_queue
        self.running = True
        self.current_task = None
        
    def run(self):
        while self.running:
            try:
                # Get task from queue with timeout
                task = self.task_queue.get(timeout=1)
                self.current_task = task
                self.worker_status.emit(self.worker_id, "busy")
                
                # Process task
                result = self._process_task(task)
                self.task_completed.emit(result)
                
                self.current_task = None
                self.worker_status.emit(self.worker_id, "idle")
                
            except queue.Empty:
                self.worker_status.emit(self.worker_id, "idle")
                continue
            except Exception as e:
                self.worker_status.emit(self.worker_id, "error")
                print(f"Worker {self.worker_id} error: {e}")
    
    def _process_task(self, task: MarketTask) -> TaskResult:
        """Process a single market task"""
        start_time = time.time()
        
        try:
            # Make API call
            formatted_ts = task.timestamp.replace(' ', '+')
            url = (f"{BASE_URL}?competition_id=1&tab=&period={formatted_ts}"
                   f"&sub_type_id={task.market['id']}&level=4&platform=desktop"
                   f"&view=odileague&auto=false&resource=virtuals")
            
            response = requests.get(url, headers=HEADERS, timeout=10)
            
            matches_found = 0
            odds_saved = 0
            
            if response.status_code == 200:
                data = response.json()
                matches = data.get('data', {}).get('matches', [])
                matches_found = len(matches)
                
                for match in matches:
                    odds_saved += len(match.get('markets', []))
                
                success = True
                error = None
            else:
                success = False
                error = f"HTTP {response.status_code}"
            
            duration_ms = int((time.time() - start_time) * 1000)
            
            return TaskResult(
                task_id=task.task_id,
                worker_id=self.worker_id,
                timestamp=task.timestamp,
                market_id=task.market['id'],
                market_name=task.market['name'],
                success=success,
                matches_found=matches_found,
                odds_saved=odds_saved,
                duration_ms=duration_ms,
                error=error
            )
            
        except Exception as e:
            duration_ms = int((time.time() - start_time) * 1000)
            return TaskResult(
                task_id=task.task_id,
                worker_id=self.worker_id,
                timestamp=task.timestamp,
                market_id=task.market['id'],
                market_name=task.market['name'],
                success=False,
                matches_found=0,
                odds_saved=0,
                duration_ms=duration_ms,
                error=str(e)
            )
    
    def stop(self):
        self.running = False


class TimestampWorkerThread(QThread):
    """Worker thread for managing timestamps"""
    
    timestamp_submitted = pyqtSignal(dict)
    log_message = pyqtSignal(str)
    
    def __init__(self, timestamp_data: Dict, market_pool):
        super().__init__()
        self.timestamp_data = timestamp_data
        self.market_pool = market_pool
        self.task_ids = []
        
    def run(self):
        timestamp = self.timestamp_data['timestamp']
        self.log_message.emit(f"📅 Processing timestamp: {timestamp}")
        
        # Submit each market to the pool
        for market in ALL_MARKETS:
            # Check timer
            should_continue = self._check_timer(timestamp)
            if not should_continue:
                self.log_message.emit(f"⏰ Timer expired for {timestamp}, stopping")
                break
            
            # Submit task
            task_id = str(uuid.uuid4())[:8]
            task = MarketTask(
                task_id=task_id,
                timestamp=timestamp,
                market=market,
                batch_id=self.timestamp_data['batch_id'],
                mode=self.timestamp_data['mode'],
                submitted_at=time.time(),
                priority=self._calculate_priority(market, self.timestamp_data['seconds_remaining'])
            )
            
            self.market_pool['queue'].put(task)
            self.task_ids.append(task_id)
            
            # Small delay
            time.sleep(0.05)
        
        self.log_message.emit(f"✅ Submitted {len(self.task_ids)} markets for {timestamp}")
    
    def _check_timer(self, timestamp: str) -> bool:
        """Check if timestamp still has time"""
        try:
            match_time = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
            seconds_left = (match_time - datetime.now()).total_seconds()
            return seconds_left >= 30
        except:
            return False
    
    def _calculate_priority(self, market: Dict, seconds_left: int) -> int:
        """Calculate task priority"""
        if seconds_left < 60:
            base = TaskPriority.CRITICAL.value
        elif seconds_left < 300:
            base = TaskPriority.HIGH.value
        else:
            base = TaskPriority.MEDIUM.value
        
        # Adjust for market importance
        market_priority = market.get('priority', 3)
        return base + (market_priority - 3)


# ============================================
# GUI COMPONENTS
# ============================================

class WorkerStatusWidget(QWidget):
    """Widget showing worker status with progress"""
    
    def __init__(self, worker_id: int, parent=None):
        super().__init__(parent)
        self.worker_id = worker_id
        self.status = "idle"
        self.current_task = ""
        self.progress = 0
        self.init_ui()
        
    def init_ui(self):
        layout = QHBoxLayout()
        layout.setContentsMargins(5, 2, 5, 2)
        
        # Worker ID label
        self.id_label = QLabel(f"W{self.worker_id}")
        self.id_label.setFixedWidth(40)
        self.id_label.setStyleSheet("font-weight: bold; color: #2196F3;")
        layout.addWidget(self.id_label)
        
        # Status indicator
        self.status_indicator = QLabel("●")
        self.status_indicator.setFixedWidth(20)
        self.update_status_color()
        layout.addWidget(self.status_indicator)
        
        # Current task
        self.task_label = QLabel("Idle")
        self.task_label.setStyleSheet("color: #666;")
        layout.addWidget(self.task_label, 1)
        
        # Progress bar
        self.progress_bar = QProgressBar()
        self.progress_bar.setFixedWidth(100)
        self.progress_bar.setFixedHeight(15)
        self.progress_bar.setVisible(False)
        layout.addWidget(self.progress_bar)
        
        self.setLayout(layout)
    
    def update_status(self, status: str, task: str = "", progress: int = 0):
        self.status = status
        self.current_task = task
        self.progress = progress
        
        self.update_status_color()
        
        if status == "busy":
            self.task_label.setText(task[:30] + "..." if len(task) > 30 else task)
            self.progress_bar.setVisible(True)
            self.progress_bar.setValue(progress)
        else:
            self.task_label.setText(status.capitalize())
            self.progress_bar.setVisible(False)
    
    def update_status_color(self):
        colors = {
            "idle": "#4CAF50",
            "busy": "#FFC107",
            "error": "#F44336",
            "stopped": "#9E9E9E"
        }
        color = colors.get(self.status, "#9E9E9E")
        self.status_indicator.setStyleSheet(f"color: {color}; font-size: 16px;")


class MarketPoolWidget(QWidget):
    """Widget showing market worker pool status"""
    
    def __init__(self, pool_size: int = 10, parent=None):
        super().__init__(parent)
        self.pool_size = pool_size
        self.workers = {}
        self.init_ui()
        
    def init_ui(self):
        layout = QVBoxLayout()
        
        # Header
        header = QLabel("⚙️ Market Worker Pool")
        header.setStyleSheet("font-size: 14px; font-weight: bold; color: #2196F3; padding: 5px;")
        layout.addWidget(header)
        
        # Worker list
        self.worker_widgets = {}
        for i in range(self.pool_size):
            worker = WorkerStatusWidget(i+1)
            self.worker_widgets[i+1] = worker
            layout.addWidget(worker)
        
        # Queue info
        queue_layout = QHBoxLayout()
        queue_layout.addWidget(QLabel("Queue:"))
        self.queue_size_label = QLabel("0")
        self.queue_size_label.setStyleSheet("font-weight: bold; color: #FF9800;")
        queue_layout.addWidget(self.queue_size_label)
        queue_layout.addWidget(QLabel("Active:"))
        self.active_tasks_label = QLabel("0")
        self.active_tasks_label.setStyleSheet("font-weight: bold; color: #4CAF50;")
        queue_layout.addWidget(self.active_tasks_label)
        queue_layout.addStretch()
        layout.addLayout(queue_layout)
        
        self.setLayout(layout)
    
    def update_worker(self, worker_id: int, status: str, task: str = "", progress: int = 0):
        if worker_id in self.worker_widgets:
            self.worker_widgets[worker_id].update_status(status, task, progress)
    
    def update_queue(self, size: int, active: int):
        self.queue_size_label.setText(str(size))
        self.active_tasks_label.setText(str(active))


class TimestampTableWidget(QTableWidget):
    """Table showing timestamp progress"""
    
    def __init__(self, parent=None):
        super().__init__(parent)
        self.init_ui()
        
    def init_ui(self):
        self.setColumnCount(7)
        self.setHorizontalHeaderLabels([
            "Timestamp", "Status", "Progress", "Markets", 
            "Matches", "Odds", "Time Left"
        ])
        
        # Set column widths
        self.setColumnWidth(0, 180)
        self.setColumnWidth(1, 100)
        self.setColumnWidth(2, 120)
        self.setColumnWidth(3, 80)
        self.setColumnWidth(4, 80)
        self.setColumnWidth(5, 80)
        self.setColumnWidth(6, 100)
        
        # Enable sorting
        self.setSortingEnabled(True)
        
        # Style
        self.setAlternatingRowColors(True)
        self.setStyleSheet("""
            QTableWidget {
                gridline-color: #ddd;
                selection-background-color: #e3f2fd;
            }
            QHeaderView::section {
                background-color: #f5f5f5;
                padding: 5px;
                border: 1px solid #ddd;
                font-weight: bold;
            }
        """)
    
    def add_timestamp(self, data: Dict):
        row = self.rowCount()
        self.insertRow(row)
        
        # Timestamp
        self.setItem(row, 0, QTableWidgetItem(data['timestamp']))
        
        # Status with color
        status_item = QTableWidgetItem(data['status'])
        colors = {
            'pending': '#FF9800',
            'running': '#2196F3',
            'completed': '#4CAF50',
            'failed': '#F44336'
        }
        status_item.setForeground(QBrush(QColor(colors.get(data['status'], '#000'))))
        self.setItem(row, 1, status_item)
        
        # Progress with bar
        progress_item = QTableWidgetItem(f"{data['progress']}%")
        self.setItem(row, 2, progress_item)
        
        # Markets
        self.setItem(row, 3, QTableWidgetItem(
            f"{data['completed_markets']}/{data['total_markets']}"
        ))
        
        # Matches
        self.setItem(row, 4, QTableWidgetItem(str(data['matches'])))
        
        # Odds
        self.setItem(row, 5, QTableWidgetItem(str(data['odds'])))
        
        # Time left
        time_left = data.get('time_left', '')
        time_item = QTableWidgetItem(time_left)
        if 'expired' in time_left.lower():
            time_item.setForeground(QBrush(QColor('#F44336')))
        elif 'min' in time_left:
            time_item.setForeground(QBrush(QColor('#4CAF50')))
        self.setItem(row, 6, time_item)
    
    def update_timestamp(self, timestamp: str, data: Dict):
        for row in range(self.rowCount()):
            if self.item(row, 0).text() == timestamp:
                # Update status
                status_item = self.item(row, 1)
                status_item.setText(data['status'])
                colors = {
                    'pending': '#FF9800',
                    'running': '#2196F3',
                    'completed': '#4CAF50',
                    'failed': '#F44336'
                }
                status_item.setForeground(QBrush(QColor(colors.get(data['status'], '#000'))))
                
                # Update progress
                self.item(row, 2).setText(f"{data['progress']}%")
                
                # Update markets
                self.item(row, 3).setText(
                    f"{data['completed_markets']}/{data['total_markets']}"
                )
                
                # Update matches
                self.item(row, 4).setText(str(data['matches']))
                
                # Update odds
                self.item(row, 5).setText(str(data['odds']))
                break


class PerformanceChartWidget(QWidget):
    """Widget showing real-time performance charts"""
    
    def __init__(self, parent=None):
        super().__init__(parent)
        self.init_ui()
        self.data_points = []
        self.max_points = 60
        
    def init_ui(self):
        layout = QVBoxLayout()
        
        # Create chart
        self.chart = QChart()
        self.chart.setTitle("API Calls per Second")
        self.chart.setAnimationOptions(QChart.SeriesAnimations)
        
        # Create series
        self.series = QLineSeries()
        self.series.setName("Calls/sec")
        self.series.setColor(QColor("#2196F3"))
        
        # Add to chart
        self.chart.addSeries(self.series)
        
        # Create axes
        self.axis_x = QValueAxis()
        self.axis_x.setRange(0, 60)
        self.axis_x.setLabelFormat("%d")
        self.axis_x.setTitleText("Seconds ago")
        
        self.axis_y = QValueAxis()
        self.axis_y.setRange(0, 10)
        self.axis_y.setTitleText("Calls/sec")
        
        self.chart.addAxis(self.axis_x, Qt.AlignBottom)
        self.chart.addAxis(self.axis_y, Qt.AlignLeft)
        self.series.attachAxis(self.axis_x)
        self.series.attachAxis(self.axis_y)
        
        # Chart view
        self.chart_view = QChartView(self.chart)
        self.chart_view.setRenderHint(QPainter.Antialiasing)
        self.chart_view.setMinimumHeight(200)
        
        layout.addWidget(self.chart_view)
        self.setLayout(layout)
    
    def add_data_point(self, value: float):
        self.data_points.append(value)
        if len(self.data_points) > self.max_points:
            self.data_points.pop(0)
        
        # Update series
        self.series.clear()
        for i, val in enumerate(self.data_points):
            self.series.append(i, val)
        
        # Update Y axis range
        if self.data_points:
            max_val = max(self.data_points) * 1.2
            self.axis_y.setRange(0, max(10, max_val))


class StatisticsWidget(QWidget):
    """Widget showing overall statistics"""
    
    def __init__(self, parent=None):
        super().__init__(parent)
        self.init_ui()
        
    def init_ui(self):
        layout = QGridLayout()
        
        # API Calls
        layout.addWidget(QLabel("📞 API Calls:"), 0, 0)
        self.api_calls = QLabel("0")
        self.api_calls.setStyleSheet("font-size: 18px; font-weight: bold; color: #2196F3;")
        layout.addWidget(self.api_calls, 0, 1)
        
        # Success Rate
        layout.addWidget(QLabel("✅ Success Rate:"), 0, 2)
        self.success_rate = QLabel("0%")
        self.success_rate.setStyleSheet("font-size: 18px; font-weight: bold; color: #4CAF50;")
        layout.addWidget(self.success_rate, 0, 3)
        
        # Matches Found
        layout.addWidget(QLabel("⚽ Matches:"), 1, 0)
        self.matches = QLabel("0")
        self.matches.setStyleSheet("font-size: 18px; font-weight: bold; color: #FF9800;")
        layout.addWidget(self.matches, 1, 1)
        
        # Odds Saved
        layout.addWidget(QLabel("💰 Odds:"), 1, 2)
        self.odds = QLabel("0")
        self.odds.setStyleSheet("font-size: 18px; font-weight: bold; color: #9C27B0;")
        layout.addWidget(self.odds, 1, 3)
        
        # Active Workers
        layout.addWidget(QLabel("👥 Active Workers:"), 2, 0)
        self.active_workers = QLabel("0")
        self.active_workers.setStyleSheet("font-size: 18px; font-weight: bold; color: #2196F3;")
        layout.addWidget(self.active_workers, 2, 1)
        
        # Queue Size
        layout.addWidget(QLabel("📥 Queue:"), 2, 2)
        self.queue_size = QLabel("0")
        self.queue_size.setStyleSheet("font-size: 18px; font-weight: bold; color: #FF9800;")
        layout.addWidget(self.queue_size, 2, 3)
        
        # Uptime
        layout.addWidget(QLabel("⏱️ Uptime:"), 3, 0)
        self.uptime = QLabel("00:00:00")
        self.uptime.setStyleSheet("font-size: 18px; font-weight: bold; color: #607D8B;")
        layout.addWidget(self.uptime, 3, 1)
        
        # Rate
        layout.addWidget(QLabel("⚡ Rate:"), 3, 2)
        self.rate = QLabel("0.0/s")
        self.rate.setStyleSheet("font-size: 18px; font-weight: bold; color: #4CAF50;")
        layout.addWidget(self.rate, 3, 3)
        
        self.setLayout(layout)
    
    def update_stats(self, stats: Dict):
        self.api_calls.setText(str(stats.get('api_calls', 0)))
        
        success = stats.get('api_success', 0)
        total = stats.get('api_calls', 1)
        rate = (success / total) * 100 if total > 0 else 0
        self.success_rate.setText(f"{rate:.1f}%")
        
        self.matches.setText(str(stats.get('matches', 0)))
        self.odds.setText(str(stats.get('odds', 0)))
        self.active_workers.setText(str(stats.get('active_workers', 0)))
        self.queue_size.setText(str(stats.get('queue_size', 0)))
        
        # Uptime
        uptime_seconds = stats.get('uptime', 0)
        hours = uptime_seconds // 3600
        minutes = (uptime_seconds % 3600) // 60
        seconds = uptime_seconds % 60
        self.uptime.setText(f"{hours:02d}:{minutes:02d}:{seconds:02d}")
        
        # Rate
        self.rate.setText(f"{stats.get('rate', 0):.1f}/s")


class LogWidget(QTextEdit):
    """Widget for displaying logs"""
    
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setReadOnly(True)
        self.setMaximumHeight(150)
        self.setStyleSheet("""
            QTextEdit {
                background-color: #1e1e1e;
                color: #d4d4d4;
                font-family: 'Consolas', monospace;
                font-size: 10px;
                border: 1px solid #333;
            }
        """)
    
    def add_log(self, message: str, level: str = "info"):
        timestamp = datetime.now().strftime("%H:%M:%S")
        
        colors = {
            "info": "#d4d4d4",
            "success": "#4CAF50",
            "warning": "#FF9800",
            "error": "#F44336",
            "debug": "#9C27B0"
        }
        color = colors.get(level, "#d4d4d4")
        
        formatted = f'<span style="color: #888;">[{timestamp}]</span> ' \
                   f'<span style="color: {color};">{message}</span><br>'
        
        self.insertHtml(formatted)
        self.verticalScrollBar().setValue(self.verticalScrollBar().maximum())


class SettingsWidget(QWidget):
    """Widget for application settings"""
    
    settings_changed = pyqtSignal(dict)
    
    def __init__(self, parent=None):
        super().__init__(parent)
        self.init_ui()
        
    def init_ui(self):
        layout = QGridLayout()
        
        # Timer threshold
        layout.addWidget(QLabel("Timer Threshold (seconds):"), 0, 0)
        self.timer_threshold = QSpinBox()
        self.timer_threshold.setRange(10, 300)
        self.timer_threshold.setValue(30)
        self.timer_threshold.valueChanged.connect(self.on_settings_changed)
        layout.addWidget(self.timer_threshold, 0, 1)
        
        # Max timestamp workers
        layout.addWidget(QLabel("Max Timestamp Workers:"), 1, 0)
        self.timestamp_workers = QSpinBox()
        self.timestamp_workers.setRange(1, 10)
        self.timestamp_workers.setValue(4)
        self.timestamp_workers.valueChanged.connect(self.on_settings_changed)
        layout.addWidget(self.timestamp_workers, 1, 1)
        
        # Market pool size
        layout.addWidget(QLabel("Market Pool Size:"), 2, 0)
        self.market_pool = QSpinBox()
        self.market_pool.setRange(5, 30)
        self.market_pool.setValue(15)
        self.market_pool.valueChanged.connect(self.on_settings_changed)
        layout.addWidget(self.market_pool, 2, 1)
        
        # Request delay
        layout.addWidget(QLabel("Request Delay (ms):"), 3, 0)
        self.request_delay = QSpinBox()
        self.request_delay.setRange(100, 2000)
        self.request_delay.setValue(300)
        self.request_delay.valueChanged.connect(self.on_settings_changed)
        layout.addWidget(self.request_delay, 3, 1)
        
        # Continuous interval
        layout.addWidget(QLabel("Continuous Interval (s):"), 4, 0)
        self.continuous_interval = QSpinBox()
        self.continuous_interval.setRange(30, 600)
        self.continuous_interval.setValue(60)
        self.continuous_interval.valueChanged.connect(self.on_settings_changed)
        layout.addWidget(self.continuous_interval, 4, 1)
        
        # Max empty scans
        layout.addWidget(QLabel("Max Empty Scans:"), 5, 0)
        self.max_empty = QSpinBox()
        self.max_empty.setRange(1, 10)
        self.max_empty.setValue(3)
        self.max_empty.valueChanged.connect(self.on_settings_changed)
        layout.addWidget(self.max_empty, 5, 1)
        
        # Market selection
        layout.addWidget(QLabel("Market Categories:"), 6, 0)
        
        market_layout = QHBoxLayout()
        self.all_markets = QCheckBox("All Markets")
        self.all_markets.setChecked(True)
        self.all_markets.stateChanged.connect(self.on_market_selection)
        market_layout.addWidget(self.all_markets)
        
        self.main_markets = QCheckBox("Main")
        self.main_markets.stateChanged.connect(self.on_market_selection)
        market_layout.addWidget(self.main_markets)
        
        self.goal_markets = QCheckBox("Goals")
        self.goal_markets.stateChanged.connect(self.on_market_selection)
        market_layout.addWidget(self.goal_markets)
        
        self.special_markets = QCheckBox("Special")
        self.special_markets.stateChanged.connect(self.on_market_selection)
        market_layout.addWidget(self.special_markets)
        
        layout.addLayout(market_layout, 6, 1)
        
        self.setLayout(layout)
    
    def on_settings_changed(self):
        settings = {
            'timer_threshold': self.timer_threshold.value(),
            'timestamp_workers': self.timestamp_workers.value(),
            'market_pool': self.market_pool.value(),
            'request_delay': self.request_delay.value(),
            'continuous_interval': self.continuous_interval.value(),
            'max_empty': self.max_empty.value(),
            'markets': self.get_selected_markets()
        }
        self.settings_changed.emit(settings)
    
    def on_market_selection(self):
        if self.all_markets.isChecked():
            self.main_markets.setChecked(True)
            self.goal_markets.setChecked(True)
            self.special_markets.setChecked(True)
        self.on_settings_changed()
    
    def get_selected_markets(self) -> List[Dict]:
        if self.all_markets.isChecked():
            return ALL_MARKETS
        
        selected = []
        categories = []
        if self.main_markets.isChecked():
            categories.append('main')
        if self.goal_markets.isChecked():
            categories.append('goals')
        if self.special_markets.isChecked():
            categories.extend(['special', 'halftime', 'handicap', 'combo', 'team'])
        
        for market in ALL_MARKETS:
            if market.get('category') in categories:
                selected.append(market)
        
        return selected


# ============================================
# MAIN APPLICATION WINDOW
# ============================================

class MainWindow(QMainWindow):
    """Main application window"""
    
    def __init__(self):
        super().__init__()
        self.setWindowTitle("ODIBETS Ultimate Scanner v6.0")
        self.setGeometry(100, 100, 1400, 900)
        
        # Application state
        self.running = False
        self.mode = "single"
        self.start_time = None
        self.stats = {
            'api_calls': 0,
            'api_success': 0,
            'api_failed': 0,
            'matches': 0,
            'odds': 0,
            'active_workers': 0,
            'queue_size': 0,
            'uptime': 0,
            'rate': 0
        }
        
        # Worker components
        self.market_pool = {
            'queue': queue.PriorityQueue(),
            'workers': [],
            'task_results': queue.Queue()
        }
        self.timestamp_workers = []
        
        # Initialize UI
        self.init_ui()
        self.init_workers()
        self.init_timers()
        
        # Apply dark theme
        self.apply_dark_theme()
    
    def init_ui(self):
        """Initialize the user interface"""
        
        # Create central widget
        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        
        # Main layout
        main_layout = QVBoxLayout()
        central_widget.setLayout(main_layout)
        
        # Create toolbar
        self.create_toolbar()
        
        # Create status bar
        self.statusBar = QStatusBar()
        self.setStatusBar(self.statusBar)
        self.statusBar.showMessage("Ready")
        
        # Create tab widget
        tabs = QTabWidget()
        main_layout.addWidget(tabs)
        
        # Dashboard tab
        dashboard_tab = self.create_dashboard_tab()
        tabs.addTab(dashboard_tab, "📊 Dashboard")
        
        # Workers tab
        workers_tab = self.create_workers_tab()
        tabs.addTab(workers_tab, "👥 Workers")
        
        # Timestamps tab
        timestamps_tab = self.create_timestamps_tab()
        tabs.addTab(timestamps_tab, "📅 Timestamps")
        
        # Settings tab
        settings_tab = self.create_settings_tab()
        tabs.addTab(settings_tab, "⚙️ Settings")
        
        # Logs tab
        logs_tab = self.create_logs_tab()
        tabs.addTab(logs_tab, "📋 Logs")
        
        # Statistics tab
        stats_tab = self.create_stats_tab()
        tabs.addTab(stats_tab, "📈 Statistics")
    
    def create_toolbar(self):
        """Create the toolbar"""
        toolbar = QToolBar()
        toolbar.setMovable(False)
        toolbar.setIconSize(QSize(24, 24))
        self.addToolBar(toolbar)
        
        # Start button
        self.start_action = QAction("▶️ Start", self)
        self.start_action.triggered.connect(self.start_scan)
        toolbar.addAction(self.start_action)
        
        # Stop button
        self.stop_action = QAction("⏹️ Stop", self)
        self.stop_action.triggered.connect(self.stop_scan)
        self.stop_action.setEnabled(False)
        toolbar.addAction(self.stop_action)
        
        toolbar.addSeparator()
        
        # Mode selector
        toolbar.addWidget(QLabel("Mode:"))
        self.mode_combo = QComboBox()
        self.mode_combo.addItems(["Single Scan", "Continuous Mode"])
        self.mode_combo.currentTextChanged.connect(self.on_mode_changed)
        toolbar.addWidget(self.mode_combo)
        
        toolbar.addSeparator()
        
        # Export button
        export_action = QAction("💾 Export Data", self)
        export_action.triggered.connect(self.export_data)
        toolbar.addAction(export_action)
        
        # Clear button
        clear_action = QAction("🗑️ Clear Logs", self)
        clear_action.triggered.connect(self.clear_logs)
        toolbar.addAction(clear_action)
    
    def create_dashboard_tab(self) -> QWidget:
        """Create the main dashboard tab"""
        widget = QWidget()
        layout = QVBoxLayout()
        
        # Statistics widget at top
        self.stats_widget = StatisticsWidget()
        layout.addWidget(self.stats_widget)
        
        # Splitter for charts and workers
        splitter = QSplitter(Qt.Horizontal)
        
        # Left side - Performance chart
        left_widget = QWidget()
        left_layout = QVBoxLayout()
        
        self.chart_widget = PerformanceChartWidget()
        left_layout.addWidget(self.chart_widget)
        
        # Market pool status
        self.market_pool_widget = MarketPoolWidget(pool_size=10)
        left_layout.addWidget(self.market_pool_widget)
        
        left_widget.setLayout(left_layout)
        splitter.addWidget(left_widget)
        
        # Right side - Recent activity
        right_widget = QWidget()
        right_layout = QVBoxLayout()
        
        right_layout.addWidget(QLabel("Recent Activity"))
        self.activity_table = QTableWidget()
        self.activity_table.setColumnCount(4)
        self.activity_table.setHorizontalHeaderLabels(["Time", "Event", "Worker", "Details"])
        right_layout.addWidget(self.activity_table)
        
        right_widget.setLayout(right_layout)
        splitter.addWidget(right_widget)
        
        splitter.setSizes([700, 300])
        layout.addWidget(splitter)
        
        widget.setLayout(layout)
        return widget
    
    def create_workers_tab(self) -> QWidget:
        """Create the workers management tab"""
        widget = QWidget()
        layout = QVBoxLayout()
        
        # Worker controls
        controls_group = QGroupBox("Worker Controls")
        controls_layout = QHBoxLayout()
        
        controls_layout.addWidget(QLabel("Timestamp Workers:"))
        self.ts_workers_spin = QSpinBox()
        self.ts_workers_spin.setRange(1, 10)
        self.ts_workers_spin.setValue(4)
        controls_layout.addWidget(self.ts_workers_spin)
        
        controls_layout.addWidget(QLabel("Market Workers:"))
        self.mkt_workers_spin = QSpinBox()
        self.mkt_workers_spin.setRange(5, 30)
        self.mkt_workers_spin.setValue(15)
        controls_layout.addWidget(self.mkt_workers_spin)
        
        controls_layout.addStretch()
        
        apply_btn = QPushButton("Apply")
        apply_btn.clicked.connect(self.update_worker_count)
        controls_layout.addWidget(apply_btn)
        
        controls_group.setLayout(controls_layout)
        layout.addWidget(controls_group)
        
        # Worker status tables
        splitter = QSplitter(Qt.Vertical)
        
        # Timestamp workers
        ts_widget = QWidget()
        ts_layout = QVBoxLayout()
        ts_layout.addWidget(QLabel("📅 Timestamp Workers"))
        
        self.ts_worker_table = QTableWidget()
        self.ts_worker_table.setColumnCount(5)
        self.ts_worker_table.setHorizontalHeaderLabels([
            "Worker", "Status", "Current Timestamp", "Progress", "Markets"
        ])
        ts_layout.addWidget(self.ts_worker_table)
        ts_widget.setLayout(ts_layout)
        splitter.addWidget(ts_widget)
        
        # Market workers
        mkt_widget = QWidget()
        mkt_layout = QVBoxLayout()
        mkt_layout.addWidget(QLabel("⚙️ Market Workers"))
        
        self.mkt_worker_table = QTableWidget()
        self.mkt_worker_table.setColumnCount(5)
        self.mkt_worker_table.setHorizontalHeaderLabels([
            "Worker", "Status", "Current Task", "Completed", "Specialization"
        ])
        mkt_layout.addWidget(self.mkt_worker_table)
        mkt_widget.setLayout(mkt_layout)
        splitter.addWidget(mkt_widget)
        
        layout.addWidget(splitter)
        
        widget.setLayout(layout)
        return widget
    
    def create_timestamps_tab(self) -> QWidget:
        """Create the timestamps management tab"""
        widget = QWidget()
        layout = QVBoxLayout()
        
        # Control buttons
        controls_layout = QHBoxLayout()
        
        refresh_btn = QPushButton("🔄 Refresh Timestamps")
        refresh_btn.clicked.connect(self.refresh_timestamps)
        controls_layout.addWidget(refresh_btn)
        
        controls_layout.addStretch()
        
        layout.addLayout(controls_layout)
        
        # Timestamp table
        self.timestamp_table = TimestampTableWidget()
        layout.addWidget(self.timestamp_table)
        
        # Summary
        summary_layout = QHBoxLayout()
        summary_layout.addWidget(QLabel("Total:"))
        self.total_timestamps_label = QLabel("0")
        summary_layout.addWidget(self.total_timestamps_label)
        
        summary_layout.addWidget(QLabel("Completed:"))
        self.completed_timestamps_label = QLabel("0")
        summary_layout.addWidget(self.completed_timestamps_label)
        
        summary_layout.addWidget(QLabel("Failed:"))
        self.failed_timestamps_label = QLabel("0")
        summary_layout.addWidget(self.failed_timestamps_label)
        
        summary_layout.addStretch()
        layout.addLayout(summary_layout)
        
        widget.setLayout(layout)
        return widget
    
    def create_settings_tab(self) -> QWidget:
        """Create the settings tab"""
        widget = QWidget()
        layout = QVBoxLayout()
        
        # Settings widget
        self.settings_widget = SettingsWidget()
        self.settings_widget.settings_changed.connect(self.on_settings_changed)
        layout.addWidget(self.settings_widget)
        
        # Database info
        db_group = QGroupBox("Database Information")
        db_layout = QGridLayout()
        
        db_layout.addWidget(QLabel("Database Path:"), 0, 0)
        self.db_path_label = QLabel(os.path.abspath("odibets_data.db"))
        db_layout.addWidget(self.db_path_label, 0, 1)
        
        db_layout.addWidget(QLabel("Size:"), 1, 0)
        self.db_size_label = QLabel(self.get_db_size())
        db_layout.addWidget(self.db_size_label, 1, 1)
        
        db_layout.addWidget(QLabel("Records:"), 2, 0)
        self.db_records_label = QLabel(self.get_db_record_count())
        db_layout.addWidget(self.db_records_label, 2, 1)
        
        db_group.setLayout(db_layout)
        layout.addWidget(db_group)
        
        # Buttons
        btn_layout = QHBoxLayout()
        
        backup_btn = QPushButton("📀 Backup Database")
        backup_btn.clicked.connect(self.backup_database)
        btn_layout.addWidget(backup_btn)
        
        reset_btn = QPushButton("⚠️ Reset Settings")
        reset_btn.clicked.connect(self.reset_settings)
        btn_layout.addWidget(reset_btn)
        
        btn_layout.addStretch()
        layout.addLayout(btn_layout)
        
        layout.addStretch()
        widget.setLayout(layout)
        return widget
    
    def create_logs_tab(self) -> QWidget:
        """Create the logs tab"""
        widget = QWidget()
        layout = QVBoxLayout()
        
        # Log controls
        controls_layout = QHBoxLayout()
        
        controls_layout.addWidget(QLabel("Log Level:"))
        self.log_level = QComboBox()
        self.log_level.addItems(["DEBUG", "INFO", "WARNING", "ERROR"])
        controls_layout.addWidget(self.log_level)
        
        controls_layout.addStretch()
        
        clear_logs_btn = QPushButton("Clear Logs")
        clear_logs_btn.clicked.connect(self.clear_logs)
        controls_layout.addWidget(clear_logs_btn)
        
        save_logs_btn = QPushButton("Save Logs")
        save_logs_btn.clicked.connect(self.save_logs)
        controls_layout.addWidget(save_logs_btn)
        
        layout.addLayout(controls_layout)
        
        # Log widget
        self.log_widget = LogWidget()
        layout.addWidget(self.log_widget)
        
        widget.setLayout(layout)
        return widget
    
    def create_stats_tab(self) -> QWidget:
        """Create the statistics tab"""
        widget = QWidget()
        layout = QVBoxLayout()
        
        # Historical charts
        charts_layout = QHBoxLayout()
        
        # API calls chart
        api_chart = QChart()
        api_chart.setTitle("API Calls History")
        self.api_series = QLineSeries()
        api_chart.addSeries(self.api_series)
        api_chart.createDefaultAxes()
        
        api_view = QChartView(api_chart)
        api_view.setMinimumHeight(200)
        charts_layout.addWidget(api_view)
        
        # Matches chart
        match_chart = QChart()
        match_chart.setTitle("Matches Found")
        self.match_series = QBarSeries()
        match_chart.addSeries(self.match_series)
        match_chart.createDefaultAxes()
        
        match_view = QChartView(match_chart)
        match_view.setMinimumHeight(200)
        charts_layout.addWidget(match_view)
        
        layout.addLayout(charts_layout)
        
        # Worker efficiency
        efficiency_group = QGroupBox("Worker Efficiency")
        efficiency_layout = QGridLayout()
        
        efficiency_layout.addWidget(QLabel("Worker"), 0, 0)
        efficiency_layout.addWidget(QLabel("Tasks"), 0, 1)
        efficiency_layout.addWidget(QLabel("Success Rate"), 0, 2)
        efficiency_layout.addWidget(QLabel("Avg Time"), 0, 3)
        
        for i in range(10):
            efficiency_layout.addWidget(QLabel(f"Worker {i+1}"), i+1, 0)
            efficiency_layout.addWidget(QLabel("0"), i+1, 1)
            efficiency_layout.addWidget(QLabel("0%"), i+1, 2)
            efficiency_layout.addWidget(QLabel("0ms"), i+1, 3)
        
        efficiency_group.setLayout(efficiency_layout)
        layout.addWidget(efficiency_group)
        
        widget.setLayout(layout)
        return widget
    
    def init_workers(self):
        """Initialize worker threads"""
        # Create market workers
        for i in range(15):  # Market pool size
            worker = MarketWorkerThread(i+1, self.market_pool['queue'])
            worker.task_completed.connect(self.on_task_completed)
            worker.worker_status.connect(self.on_worker_status)
            self.market_pool['workers'].append(worker)
            worker.start()
    
    def init_timers(self):
        """Initialize update timers"""
        # Stats update timer
        self.stats_timer = QTimer()
        self.stats_timer.timeout.connect(self.update_stats)
        self.stats_timer.start(1000)  # Update every second
        
        # UI update timer
        self.ui_timer = QTimer()
        self.ui_timer.timeout.connect(self.update_ui)
        self.ui_timer.start(500)  # Update every 500ms
        
        self.start_time = datetime.now()
    
    def apply_dark_theme(self):
        """Apply dark theme to the application"""
        dark_palette = QPalette()
        
        # Set colors
        dark_palette.setColor(QPalette.Window, QColor(53, 53, 53))
        dark_palette.setColor(QPalette.WindowText, Qt.white)
        dark_palette.setColor(QPalette.Base, QColor(25, 25, 25))
        dark_palette.setColor(QPalette.AlternateBase, QColor(53, 53, 53))
        dark_palette.setColor(QPalette.ToolTipBase, Qt.white)
        dark_palette.setColor(QPalette.ToolTipText, Qt.white)
        dark_palette.setColor(QPalette.Text, Qt.white)
        dark_palette.setColor(QPalette.Button, QColor(53, 53, 53))
        dark_palette.setColor(QPalette.ButtonText, Qt.white)
        dark_palette.setColor(QPalette.BrightText, Qt.red)
        dark_palette.setColor(QPalette.Link, QColor(42, 130, 218))
        dark_palette.setColor(QPalette.Highlight, QColor(42, 130, 218))
        dark_palette.setColor(QPalette.HighlightedText, Qt.black)
        
        self.setPalette(dark_palette)
    
    # ============================================
    # SLOT FUNCTIONS
    # ============================================
    
    def start_scan(self):
        """Start scanning"""
        self.running = True
        self.start_action.setEnabled(False)
        self.stop_action.setEnabled(True)
        
        self.mode = "continuous" if self.mode_combo.currentText() == "Continuous Mode" else "single"
        
        self.log_widget.add_log(f"Starting {self.mode} scan...", "success")
        
        # Start scanning in background thread
        self.scan_thread = threading.Thread(target=self.run_scan)
        self.scan_thread.daemon = True
        self.scan_thread.start()
    
    def run_scan(self):
        """Run the actual scanning process"""
        if self.mode == "single":
            self.run_single_scan()
        else:
            self.run_continuous_scan()
    
    def run_single_scan(self):
        """Run single mode scan"""
        try:
            # Discover timestamps
            self.log_widget.add_log("Discovering timestamps...", "info")
            timestamps = self.discover_timestamps()
            
            if not timestamps:
                self.log_widget.add_log("No timestamps found", "warning")
                return
            
            self.log_widget.add_log(f"Found {len(timestamps)} timestamps", "success")
            
            # Process each timestamp
            for ts in timestamps:
                if not self.running:
                    break
                
                # Validate
                validation = self.validate_timestamp(ts['timestamp'])
                
                if validation['is_valid']:
                    # Check timer
                    if validation['seconds_remaining'] < 30:
                        self.log_widget.add_log(
                            f"Skipping {ts['timestamp']} - only {validation['seconds_remaining']}s left",
                            "warning"
                        )
                        continue
                    
                    # Submit timestamp
                    self.submit_timestamp(ts, validation)
                    
        except Exception as e:
            self.log_widget.add_log(f"Error in scan: {e}", "error")
    
    def run_continuous_scan(self):
        """Run continuous mode scan"""
        cycle = 0
        empty_scans = 0
        
        while self.running:
            cycle += 1
            self.log_widget.add_log(f"Starting cycle {cycle}", "info")
            
            try:
                # Discover timestamps
                timestamps = self.discover_timestamps()
                
                if not timestamps:
                    empty_scans += 1
                    if empty_scans >= 3:
                        self.log_widget.add_log("Too many empty scans, stopping", "warning")
                        break
                    
                    time.sleep(60)
                    continue
                
                empty_scans = 0
                
                # Process timestamps
                for ts in timestamps:
                    if not self.running:
                        break
                    
                    validation = self.validate_timestamp(ts['timestamp'])
                    
                    if validation['is_valid'] and validation['seconds_remaining'] >= 30:
                        self.submit_timestamp(ts, validation)
                
                # Wait for next cycle
                self.log_widget.add_log(f"Cycle {cycle} complete, waiting...", "success")
                for i in range(60):
                    if not self.running:
                        break
                    time.sleep(1)
                    
            except Exception as e:
                self.log_widget.add_log(f"Error in cycle {cycle}: {e}", "error")
                time.sleep(10)
    
    def discover_timestamps(self) -> List[Dict]:
        """Discover available timestamps"""
        url = f"{BASE_URL}?competition_id=1&tab=&level=3&platform=desktop&view=odileague&resource=virtuals"
        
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
            self.log_widget.add_log(f"Discovery error: {e}", "error")
            return []
    
    def validate_timestamp(self, timestamp: str) -> Dict:
        """Validate a timestamp"""
        formatted_ts = timestamp.replace(' ', '+')
        url = (f"{BASE_URL}?competition_id=1&tab=&period={formatted_ts}"
               f"&level=4&platform=desktop&view=odileague&auto=false&resource=virtuals")
        
        try:
            response = requests.get(url, headers=HEADERS, timeout=10)
            
            if response.status_code != 200:
                return {'is_valid': False}
            
            data = response.json()
            matches = data.get('data', {}).get('matches', [])
            
            # Count pre-match
            pre_match = 0
            for match in matches:
                if 'markets' in match and len(match['markets']) > 0:
                    if match.get('result') == "0:0":
                        pre_match += 1
            
            # Calculate time remaining
            try:
                match_time = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
                seconds_left = (match_time - datetime.now()).total_seconds()
            except:
                seconds_left = 0
            
            return {
                'is_valid': pre_match > 0,
                'pre_match_count': pre_match,
                'seconds_remaining': int(seconds_left)
            }
            
        except Exception as e:
            return {'is_valid': False}
    
    def submit_timestamp(self, ts: Dict, validation: Dict):
        """Submit a timestamp for processing"""
        timestamp_data = {
            'timestamp': ts['timestamp'],
            'pre_match_count': validation['pre_match_count'],
            'seconds_remaining': validation['seconds_remaining'],
            'batch_id': f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            'mode': self.mode
        }
        
        # Create worker thread
        worker = TimestampWorkerThread(timestamp_data, self.market_pool)
        worker.log_message.connect(self.log_widget.add_log)
        worker.finished.connect(lambda: self.on_timestamp_complete(ts['timestamp']))
        worker.start()
        
        self.timestamp_workers.append(worker)
        
        # Add to table
        self.timestamp_table.add_timestamp({
            'timestamp': ts['timestamp'],
            'status': 'running',
            'progress': 0,
            'total_markets': len(ALL_MARKETS),
            'completed_markets': 0,
            'matches': 0,
            'odds': 0,
            'time_left': f"{validation['seconds_remaining']}s"
        })
    
    def stop_scan(self):
        """Stop scanning"""
        self.running = False
        self.start_action.setEnabled(True)
        self.stop_action.setEnabled(False)
        self.log_widget.add_log("Scan stopped by user", "warning")
    
    def on_mode_changed(self, mode: str):
        """Handle mode change"""
        self.mode = "continuous" if mode == "Continuous Mode" else "single"
        self.log_widget.add_log(f"Mode changed to {self.mode}", "info")
    
    def on_task_completed(self, result: TaskResult):
        """Handle completed task"""
        self.stats['api_calls'] += 1
        
        if result.success:
            self.stats['api_success'] += 1
            self.stats['matches'] += result.matches_found
            self.stats['odds'] += result.odds_saved
            
            # Update chart
            self.chart_widget.add_data_point(1)
            
            # Update timestamp in table
            self.timestamp_table.update_timestamp(result.timestamp, {
                'status': 'running',
                'progress': 50,  # Would need real progress
                'completed_markets': 1,
                'total_markets': len(ALL_MARKETS),
                'matches': self.stats['matches'],
                'odds': self.stats['odds']
            })
            
        else:
            self.stats['api_failed'] += 1
            self.chart_widget.add_data_point(0)
            self.log_widget.add_log(
                f"Task failed: {result.market_name} - {result.error}",
                "error"
            )
    
    def on_worker_status(self, worker_id: int, status: str):
        """Handle worker status updates"""
        self.market_pool_widget.update_worker(worker_id, status)
        
        # Update active workers count
        active = sum(1 for w in self.market_pool['workers'] 
                    if w.isRunning() and w.current_task)
        self.stats['active_workers'] = active
    
    def on_timestamp_complete(self, timestamp: str):
        """Handle timestamp completion"""
        self.timestamp_table.update_timestamp(timestamp, {
            'status': 'completed',
            'progress': 100
        })
        self.log_widget.add_log(f"Timestamp completed: {timestamp}", "success")
    
    def on_settings_changed(self, settings: Dict):
        """Handle settings changes"""
        self.log_widget.add_log("Settings updated", "info")
        # Apply settings to configuration
    
    def update_stats(self):
        """Update statistics"""
        if self.start_time:
            self.stats['uptime'] = int((datetime.now() - self.start_time).total_seconds())
        
        # Calculate rate
        if hasattr(self, 'last_stats_time'):
            elapsed = time.time() - self.last_stats_time
            if elapsed >= 1:
                calls_diff = self.stats['api_calls'] - self.last_api_calls
                self.stats['rate'] = calls_diff / elapsed
                self.last_api_calls = self.stats['api_calls']
                self.last_stats_time = time.time()
        else:
            self.last_stats_time = time.time()
            self.last_api_calls = self.stats['api_calls']
        
        # Update queue size
        self.stats['queue_size'] = self.market_pool['queue'].qsize()
        
        # Update stats widget
        self.stats_widget.update_stats(self.stats)
    
    def update_ui(self):
        """Update UI elements"""
        # Update market pool widget queue info
        self.market_pool_widget.update_queue(
            self.market_pool['queue'].qsize(),
            self.stats['active_workers']
        )
        
        # Update worker tables
        self.update_worker_tables()
    
    def update_worker_tables(self):
        """Update worker status tables"""
        # Clear tables
        self.ts_worker_table.setRowCount(0)
        self.mkt_worker_table.setRowCount(0)
        
        # Update timestamp workers
        for i, worker in enumerate(self.timestamp_workers):
            if worker.isRunning():
                row = self.ts_worker_table.rowCount()
                self.ts_worker_table.insertRow(row)
                
                self.ts_worker_table.setItem(row, 0, QTableWidgetItem(f"TS-{i+1}"))
                self.ts_worker_table.setItem(row, 1, QTableWidgetItem("Running"))
                self.ts_worker_table.setItem(row, 2, QTableWidgetItem(
                    worker.timestamp_data.get('timestamp', '')
                ))
        
        # Update market workers
        for i, worker in enumerate(self.market_pool['workers']):
            if worker.isRunning():
                row = self.mkt_worker_table.rowCount()
                self.mkt_worker_table.insertRow(row)
                
                status = "Busy" if worker.current_task else "Idle"
                task = worker.current_task.market['name'] if worker.current_task else "-"
                
                self.mkt_worker_table.setItem(row, 0, QTableWidgetItem(f"MW-{i+1}"))
                self.mkt_worker_table.setItem(row, 1, QTableWidgetItem(status))
                self.mkt_worker_table.setItem(row, 2, QTableWidgetItem(task))
    
    def refresh_timestamps(self):
        """Refresh timestamp list"""
        self.log_widget.add_log("Refreshing timestamps...", "info")
        timestamps = self.discover_timestamps()
        self.log_widget.add_log(f"Found {len(timestamps)} timestamps", "success")
    
    def export_data(self):
        """Export data to file"""
        filename, _ = QFileDialog.getSaveFileName(
            self, "Export Data", "", "JSON Files (*.json);;CSV Files (*.csv)"
        )
        if filename:
            self.log_widget.add_log(f"Exporting data to {filename}", "info")
            # Export logic here
    
    def clear_logs(self):
        """Clear the log widget"""
        self.log_widget.clear()
        self.log_widget.add_log("Logs cleared", "info")
    
    def save_logs(self):
        """Save logs to file"""
        filename, _ = QFileDialog.getSaveFileName(
            self, "Save Logs", "", "Text Files (*.txt)"
        )
        if filename:
            with open(filename, 'w') as f:
                f.write(self.log_widget.toPlainText())
            self.log_widget.add_log(f"Logs saved to {filename}", "success")
    
    def update_worker_count(self):
        """Update worker count"""
        ts_count = self.ts_workers_spin.value()
        mkt_count = self.mkt_workers_spin.value()
        
        self.log_widget.add_log(
            f"Updating workers: {ts_count} timestamp, {mkt_count} market",
            "info"
        )
        # Worker count update logic here
    
    def get_db_size(self) -> str:
        """Get database file size"""
        try:
            size = os.path.getsize("odibets_data.db")
            if size < 1024:
                return f"{size} B"
            elif size < 1024 * 1024:
                return f"{size/1024:.1f} KB"
            else:
                return f"{size/(1024*1024):.1f} MB"
        except:
            return "0 B"
    
    def get_db_record_count(self) -> str:
        """Get database record count"""
        try:
            conn = sqlite3.connect("odibets_data.db")
            cursor = conn.cursor()
            
            cursor.execute("SELECT COUNT(*) FROM matches")
            matches = cursor.fetchone()[0]
            
            cursor.execute("SELECT COUNT(*) FROM odds")
            odds = cursor.fetchone()[0]
            
            conn.close()
            
            return f"{matches} matches, {odds} odds"
        except:
            return "Unknown"
    
    def backup_database(self):
        """Backup the database"""
        filename, _ = QFileDialog.getSaveFileName(
            self, "Backup Database", "odibets_backup.db", "Database Files (*.db)"
        )
        if filename:
            import shutil
            try:
                shutil.copy2("odibets_data.db", filename)
                self.log_widget.add_log(f"Database backed up to {filename}", "success")
            except Exception as e:
                self.log_widget.add_log(f"Backup failed: {e}", "error")
    
    def reset_settings(self):
        """Reset settings to default"""
        reply = QMessageBox.question(
            self, "Reset Settings",
            "Are you sure you want to reset all settings?",
            QMessageBox.Yes | QMessageBox.No
        )
        
        if reply == QMessageBox.Yes:
            self.settings_widget.timer_threshold.setValue(30)
            self.settings_widget.timestamp_workers.setValue(4)
            self.settings_widget.market_pool.setValue(15)
            self.settings_widget.request_delay.setValue(300)
            self.settings_widget.continuous_interval.setValue(60)
            self.settings_widget.max_empty.setValue(3)
            self.log_widget.add_log("Settings reset to default", "info")
    
    def closeEvent(self, event):
        """Handle window close event"""
        if self.running:
            reply = QMessageBox.question(
                self, "Confirm Exit",
                "Scan is still running. Are you sure you want to exit?",
                QMessageBox.Yes | QMessageBox.No
            )
            
            if reply == QMessageBox.No:
                event.ignore()
                return
        
        # Stop all workers
        self.running = False
        for worker in self.market_pool['workers']:
            worker.stop()
            worker.wait()
        
        event.accept()


# ============================================
# MAIN ENTRY POINT
# ============================================

def main():
    app = QApplication(sys.argv)
    app.setApplicationName("ODIBETS Ultimate Scanner")
    app.setOrganizationName("ODIBETS")
    
    # Set application icon
    app.setWindowIcon(app.style().standardIcon(QStyle.SP_ComputerIcon))
    
    # Create and show main window
    window = MainWindow()
    window.show()
    
    sys.exit(app.exec_())


if __name__ == "__main__":
    main()