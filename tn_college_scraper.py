"""
Tamil Nadu Engineering Colleges Scraper v2.0
=============================================
FIXES:
  - Unicode encoding error on Windows (cp1252)
  - Threading with configurable batch size (default=10)
  - Expanded college discovery (multiple sources + deeper pagination)
  - Much faster execution

Requirements:
    pip install selenium beautifulsoup4 pandas requests webdriver-manager lxml
    
Usage:
    python tn_college_scraper_v2.py --mode full --use-seed --batch-size 10
"""

import os
import sys
import re
import json
import time
import random
import logging
import hashlib
import csv
import io
from datetime import datetime
from pathlib import Path
from urllib.parse import urljoin, urlparse, quote_plus
from typing import Dict, List, Optional, Any, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock, Semaphore
import queue

import pandas as pd
import requests
from bs4 import BeautifulSoup, Tag
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import (
    TimeoutException,
    NoSuchElementException,
    StaleElementReferenceException,
    WebDriverException
)
from webdriver_manager.chrome import ChromeDriverManager


# ──────────────────────────────────────────────────────────────
# FIX #1: WINDOWS UNICODE ENCODING FIX
# ──────────────────────────────────────────────────────────────

# Fix console encoding for Windows (cp1252 can't handle ✓, ✗, etc.)
if sys.platform == "win32":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')


# ──────────────────────────────────────────────────────────────
# CONFIGURATION
# ──────────────────────────────────────────────────────────────

BASE_URL = "https://engineering.careers360.com/colleges/list-of-engineering-colleges-in-tamil-nadu"
BASE_DOMAIN = "https://www.careers360.com"
ENGINEERING_DOMAIN = "https://engineering.careers360.com"
OUTPUT_DIR = Path("tn_colleges_data")
LOG_FILE = OUTPUT_DIR / "scraper.log"
CHECKPOINT_FILE = OUTPUT_DIR / "checkpoint.json"
RAW_HTML_DIR = OUTPUT_DIR / "raw_html"
COLLEGE_JSON_DIR = OUTPUT_DIR / "college_json"

# Multiple listing URLs to maximize college discovery
LISTING_URLS = [
    "https://engineering.careers360.com/colleges/list-of-engineering-colleges-in-tamil-nadu",
    "https://engineering.careers360.com/colleges/list-of-engineering-colleges-in-tamil-nadu?sort=popularity",
    "https://engineering.careers360.com/colleges/list-of-engineering-colleges-in-tamil-nadu?sort=rating",
    "https://www.careers360.com/colleges/btech-colleges-in-tamil-nadu",
    "https://www.careers360.com/colleges/engineering-colleges-in-tamil-nadu",
    "https://engineering.careers360.com/colleges/list-of-government-engineering-colleges-in-tamil-nadu",
    "https://engineering.careers360.com/colleges/list-of-private-engineering-colleges-in-tamil-nadu",
    "https://www.careers360.com/colleges/engineering-colleges-in-chennai",
    "https://www.careers360.com/colleges/engineering-colleges-in-coimbatore",
    "https://www.careers360.com/colleges/engineering-colleges-in-madurai",
    "https://www.careers360.com/colleges/engineering-colleges-in-tiruchirappalli",
    "https://www.careers360.com/colleges/engineering-colleges-in-salem",
    "https://www.careers360.com/colleges/engineering-colleges-in-tirunelveli",
    "https://www.careers360.com/colleges/engineering-colleges-in-vellore",
    "https://www.careers360.com/colleges/engineering-colleges-in-erode",
    "https://www.careers360.com/colleges/engineering-colleges-in-thanjavur",
    "https://www.careers360.com/colleges/engineering-colleges-in-kanchipuram",
    "https://www.careers360.com/colleges/engineering-colleges-in-dindigul",
    "https://www.careers360.com/colleges/engineering-colleges-in-thoothukudi",
    "https://www.careers360.com/colleges/deemed-university-engineering-colleges-in-tamil-nadu",
    "https://www.careers360.com/colleges/autonomous-engineering-colleges-in-tamil-nadu",
    "https://www.careers360.com/colleges/aicte-approved-engineering-colleges-in-tamil-nadu",
    "https://www.careers360.com/colleges/naac-a-engineering-colleges-in-tamil-nadu",
    "https://www.careers360.com/colleges/nba-accredited-engineering-colleges-in-tamil-nadu",
]

# Suffixes for each college detail page
PAGE_SUFFIXES = {
    "overview": "",
    "courses_fees": "/courses-fees",
    "cutoff": "/cutoff",
    "admission": "/admission",
    "placement": "/placement",
    "scholarship": "/scholarship",
    "ranking": "/ranking",
    "hostel": "/hostel",
    "reviews": "/reviews",
    "faculty": "/faculty",
}

# Threading and performance settings
BATCH_SIZE = 10                 # Number of concurrent threads
MAX_DRIVERS = 10                # Max browser instances in pool
MAX_PAGES_PER_LISTING = 30      # Max pagination pages per listing URL
SCROLL_PAUSE_TIME = 1.5
PAGE_LOAD_TIMEOUT = 25
IMPLICIT_WAIT = 8
REQUEST_DELAY_MIN = 1
REQUEST_DELAY_MAX = 3
MAX_RETRIES = 3
HEADLESS = True

# Create directories
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
RAW_HTML_DIR.mkdir(parents=True, exist_ok=True)
COLLEGE_JSON_DIR.mkdir(parents=True, exist_ok=True)


# ──────────────────────────────────────────────────────────────
# FIX #1 CONTINUED: SAFE LOGGING HANDLER
# ──────────────────────────────────────────────────────────────

class SafeStreamHandler(logging.StreamHandler):
    """Stream handler that replaces unencodable characters instead of crashing."""
    def emit(self, record):
        try:
            msg = self.format(record)
            # Replace problematic Unicode characters with ASCII equivalents
            safe_replacements = {
                '\u2713': '[OK]',    # ✓
                '\u2717': '[FAIL]',  # ✗
                '\u2714': '[OK]',    # ✔
                '\u2718': '[FAIL]',  # ✘
                '\u26a0': '[WARN]',  # ⚠
                '\U0001f4ca': '[STATS]',  # 📊
                '\u2500': '-',       # ─
                '\u2550': '=',       # ═
                '\u2502': '|',       # │
            }
            for char, replacement in safe_replacements.items():
                msg = msg.replace(char, replacement)
            
            stream = self.stream
            try:
                stream.write(msg + self.terminator)
            except UnicodeEncodeError:
                # Final fallback: encode with replace
                safe_msg = msg.encode('ascii', errors='replace').decode('ascii')
                stream.write(safe_msg + self.terminator)
            self.flush()
        except Exception:
            self.handleError(record)


class SafeFileHandler(logging.FileHandler):
    """File handler that uses UTF-8 encoding."""
    def __init__(self, filename, mode='a', encoding='utf-8', delay=False):
        super().__init__(filename, mode, encoding, delay)


# Setup logging with safe handlers
logger = logging.getLogger("TNScraper")
logger.setLevel(logging.INFO)
logger.handlers.clear()

# Console handler (safe for Windows)
console_handler = SafeStreamHandler(sys.stdout)
console_handler.setLevel(logging.INFO)
console_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))

# File handler (UTF-8)
file_handler = SafeFileHandler(LOG_FILE, mode="a", encoding="utf-8")
file_handler.setLevel(logging.DEBUG)
file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))

logger.addHandler(console_handler)
logger.addHandler(file_handler)


# ──────────────────────────────────────────────────────────────
# CHECKPOINT MANAGER
# ──────────────────────────────────────────────────────────────

class CheckpointManager:
    """Thread-safe checkpoint manager with resume capability."""

    def __init__(self, filepath: Path):
        self.filepath = filepath
        self._lock = Lock()
        self.data = self._load()

    def _load(self) -> dict:
        if self.filepath.exists():
            try:
                with open(self.filepath, "r", encoding="utf-8") as f:
                    return json.load(f)
            except json.JSONDecodeError:
                logger.warning("Corrupted checkpoint file, starting fresh")
        return {
            "collected_college_links": [],
            "scraped_colleges": [],
            "failed_colleges": [],
            "last_listing_page": {},
        }

    def save(self):
        with self._lock:
            with open(self.filepath, "w", encoding="utf-8") as f:
                json.dump(self.data, f, indent=2, default=str, ensure_ascii=False)

    def is_college_scraped(self, url: str) -> bool:
        with self._lock:
            return url in self.data["scraped_colleges"]

    def mark_college_scraped(self, url: str):
        with self._lock:
            if url not in self.data["scraped_colleges"]:
                self.data["scraped_colleges"].append(url)
        self.save()

    def mark_college_failed(self, url: str, error: str):
        with self._lock:
            entry = {"url": url, "error": error, "timestamp": str(datetime.now())}
            self.data["failed_colleges"].append(entry)
        self.save()

    def add_college_links(self, links: list):
        with self._lock:
            existing = set(self.data["collected_college_links"])
            for link in links:
                if link not in existing:
                    self.data["collected_college_links"].append(link)
                    existing.add(link)
        self.save()

    def get_college_links(self) -> list:
        with self._lock:
            return list(self.data["collected_college_links"])

    def get_pending_links(self) -> list:
        with self._lock:
            scraped = set(self.data["scraped_colleges"])
            return [l for l in self.data["collected_college_links"] if l not in scraped]


# ──────────────────────────────────────────────────────────────
# BROWSER DRIVER POOL (for threading)
# ──────────────────────────────────────────────────────────────

class DriverPool:
    """
    Thread-safe pool of Chrome WebDriver instances.
    Threads borrow/return drivers instead of creating new ones.
    """

    def __init__(self, pool_size: int = MAX_DRIVERS, headless: bool = True):
        self.pool_size = pool_size
        self.headless = headless
        self._pool = queue.Queue(maxsize=pool_size)
        self._all_drivers = []
        self._lock = Lock()
        self._created = 0

    def _create_driver(self) -> webdriver.Chrome:
        """Create a single Chrome driver."""
        chrome_options = Options()
        if self.headless:
            chrome_options.add_argument("--headless=new")

        chrome_options.add_argument("--no-sandbox")
        chrome_options.add_argument("--disable-dev-shm-usage")
        chrome_options.add_argument("--disable-gpu")
        chrome_options.add_argument("--window-size=1920,1080")
        chrome_options.add_argument("--disable-blink-features=AutomationControlled")
        chrome_options.add_argument("--disable-extensions")
        chrome_options.add_argument("--disable-infobars")
        chrome_options.add_argument("--disable-notifications")
        chrome_options.add_argument("--disable-popup-blocking")
        chrome_options.add_argument("--log-level=3")  # Suppress console noise
        chrome_options.add_argument(
            f"--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            f"AppleWebKit/537.36 (KHTML, like Gecko) "
            f"Chrome/{random.randint(119, 124)}.0.0.0 Safari/537.36"
        )
        chrome_options.add_experimental_option("excludeSwitches", ["enable-automation", "enable-logging"])
        chrome_options.add_experimental_option("useAutomationExtension", False)
        
        # Reduce memory
        chrome_options.add_argument("--disable-images")
        prefs = {
            "profile.managed_default_content_settings.images": 2,
            "profile.default_content_setting_values.notifications": 2,
            "profile.default_content_setting_values.media_stream": 2,
        }
        chrome_options.add_experimental_option("prefs", prefs)

        service = Service(ChromeDriverManager().install())
        driver = webdriver.Chrome(service=service, options=chrome_options)
        driver.set_page_load_timeout(PAGE_LOAD_TIMEOUT)
        driver.implicitly_wait(IMPLICIT_WAIT)

        driver.execute_script(
            "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"
        )

        return driver

    def get_driver(self) -> webdriver.Chrome:
        """Borrow a driver from the pool (blocks if none available)."""
        try:
            return self._pool.get_nowait()
        except queue.Empty:
            with self._lock:
                if self._created < self.pool_size:
                    driver = self._create_driver()
                    self._all_drivers.append(driver)
                    self._created += 1
                    logger.info(f"Created driver {self._created}/{self.pool_size}")
                    return driver
            # Pool full, wait for one to be returned
            return self._pool.get(timeout=120)

    def return_driver(self, driver: webdriver.Chrome):
        """Return a driver to the pool."""
        try:
            # Test if driver is still alive
            _ = driver.current_url
            self._pool.put_nowait(driver)
        except Exception:
            # Driver is dead, create a replacement
            logger.warning("Dead driver detected, creating replacement")
            with self._lock:
                try:
                    driver.quit()
                except Exception:
                    pass
                new_driver = self._create_driver()
                self._all_drivers.append(new_driver)
                self._pool.put_nowait(new_driver)

    def shutdown(self):
        """Quit all drivers."""
        logger.info("Shutting down driver pool...")
        # Drain the pool
        while not self._pool.empty():
            try:
                d = self._pool.get_nowait()
                d.quit()
            except Exception:
                pass
        # Quit any remaining
        for d in self._all_drivers:
            try:
                d.quit()
            except Exception:
                pass
        logger.info("Driver pool shut down")


# ──────────────────────────────────────────────────────────────
# UTILITY FUNCTIONS
# ──────────────────────────────────────────────────────────────

def random_delay(min_s=REQUEST_DELAY_MIN, max_s=REQUEST_DELAY_MAX):
    time.sleep(random.uniform(min_s, max_s))


def safe_get(driver: webdriver.Chrome, url: str, retries: int = MAX_RETRIES) -> bool:
    for attempt in range(retries):
        try:
            driver.get(url)
            WebDriverWait(driver, PAGE_LOAD_TIMEOUT).until(
                EC.presence_of_element_located((By.TAG_NAME, "body"))
            )
            time.sleep(1.5)
            return True
        except (TimeoutException, WebDriverException) as e:
            logger.debug(f"Attempt {attempt + 1}/{retries} failed for {url}: {str(e)[:80]}")
            if attempt < retries - 1:
                time.sleep(3 * (attempt + 1))
    return False


def scroll_to_bottom(driver: webdriver.Chrome, pause: float = SCROLL_PAUSE_TIME):
    last_height = driver.execute_script("return document.body.scrollHeight")
    for _ in range(10):
        driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
        time.sleep(pause)
        new_height = driver.execute_script("return document.body.scrollHeight")
        if new_height == last_height:
            break
        last_height = new_height


def normalize_college_url(href: str) -> str:
    """Normalize college URL to a canonical form."""
    if href.startswith("/"):
        href = BASE_DOMAIN + href
    elif not href.startswith("http"):
        href = BASE_DOMAIN + "/" + href
    
    # Remove trailing page suffixes
    href = re.sub(
        r'/(courses-fees|cutoff|admission|placement|reviews|ranking|hostel|'
        r'scholarship|gallery|faculty|news|articles|questions)/?(\?.*)?$',
        '', href
    )
    href = href.rstrip("/") + "/"
    return href


def get_college_json_path(url: str) -> Path:
    url_hash = hashlib.md5(url.encode()).hexdigest()[:12]
    name_part = urlparse(url).path.strip("/").replace("/", "_")[:50]
    safe_name = re.sub(r'[^\w\-]', '_', name_part)
    return COLLEGE_JSON_DIR / f"{safe_name}_{url_hash}.json"


# ──────────────────────────────────────────────────────────────
# PHASE 1: COLLECT ALL COLLEGE LINKS (Multi-source)
# ──────────────────────────────────────────────────────────────

class CollegeDiscovery:
    """
    Discovers college URLs from multiple sources for maximum coverage.
    Targets 400+ colleges instead of just 51.
    """

    def __init__(self, checkpoint: CheckpointManager, driver_pool: DriverPool):
        self.checkpoint = checkpoint
        self.driver_pool = driver_pool
        self.found_urls = set()
        self._lock = Lock()

    def discover_all(self) -> List[str]:
        """Run all discovery methods."""
        logger.info("=" * 60)
        logger.info("PHASE 1: Discovering college links (multi-source)")
        logger.info("=" * 60)

        # Method 1: Scrape all listing URLs with pagination (threaded)
        self._scrape_listing_urls_threaded()

        # Method 2: Requests-based scraping (faster, no JS)
        self._scrape_with_requests()

        # Method 3: Search-based discovery
        self._search_based_discovery()

        # Add seed colleges
        self._add_seed_colleges()

        # Save all to checkpoint
        all_urls = list(self.found_urls)
        self.checkpoint.add_college_links(all_urls)

        logger.info(f"\nPHASE 1 COMPLETE: Discovered {len(all_urls)} unique college URLs")
        return all_urls

    def _scrape_listing_urls_threaded(self):
        """Scrape multiple listing URLs concurrently."""
        logger.info(f"Scraping {len(LISTING_URLS)} listing sources with threading...")

        with ThreadPoolExecutor(max_workers=min(5, BATCH_SIZE)) as executor:
            futures = {}
            for listing_url in LISTING_URLS:
                future = executor.submit(self._scrape_single_listing_all_pages, listing_url)
                futures[future] = listing_url

            for future in as_completed(futures):
                url = futures[future]
                try:
                    links = future.result()
                    with self._lock:
                        before = len(self.found_urls)
                        self.found_urls.update(links)
                        new = len(self.found_urls) - before
                    logger.info(f"  {url}: found {len(links)} links ({new} new). Total: {len(self.found_urls)}")
                except Exception as e:
                    logger.error(f"  Error scraping {url}: {str(e)[:80]}")

    def _scrape_single_listing_all_pages(self, base_listing_url: str) -> List[str]:
        """Scrape all pagination pages of a single listing URL."""
        driver = self.driver_pool.get_driver()
        all_links = []
        
        try:
            for page in range(1, MAX_PAGES_PER_LISTING + 1):
                if page == 1:
                    url = base_listing_url
                else:
                    separator = "&" if "?" in base_listing_url else "?"
                    url = f"{base_listing_url}{separator}page={page}"

                if not safe_get(driver, url):
                    break

                scroll_to_bottom(driver, pause=1.0)
                soup = BeautifulSoup(driver.page_source, "lxml")
                links = self._extract_college_links(soup)

                if not links:
                    break

                all_links.extend(links)
                random_delay(0.5, 1.5)

        except Exception as e:
            logger.debug(f"Error in listing scrape: {e}")
        finally:
            self.driver_pool.return_driver(driver)

        return list(set(all_links))

    def _extract_college_links(self, soup: BeautifulSoup) -> List[str]:
        """Extract college/university links from a page."""
        links = set()
        
        for a_tag in soup.find_all("a", href=True):
            href = a_tag["href"]
            
            # Match college/university URLs on careers360
            if re.search(r'careers360\.com/(university|college)/', href):
                normalized = normalize_college_url(href)
                # Verify it's a TN college (basic filter)
                links.add(normalized)
            elif re.search(r'^/(university|college)/', href):
                normalized = normalize_college_url(href)
                links.add(normalized)

        return list(links)

    def _scrape_with_requests(self):
        """Use requests (no JS) for faster scraping of some pages."""
        logger.info("Running requests-based discovery...")
        
        session = requests.Session()
        session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        })

        for listing_url in LISTING_URLS:
            for page in range(1, 20):
                try:
                    if page == 1:
                        url = listing_url
                    else:
                        sep = "&" if "?" in listing_url else "?"
                        url = f"{listing_url}{sep}page={page}"

                    resp = session.get(url, timeout=15)
                    if resp.status_code != 200:
                        break

                    soup = BeautifulSoup(resp.text, "lxml")
                    links = self._extract_college_links(soup)

                    if not links:
                        break

                    with self._lock:
                        self.found_urls.update(links)

                    time.sleep(0.5)

                except Exception as e:
                    logger.debug(f"Requests error for {listing_url} page {page}: {e}")
                    break

        logger.info(f"  Requests-based discovery total: {len(self.found_urls)}")

    def _search_based_discovery(self):
        """Search for more colleges using Careers360 search."""
        logger.info("Running search-based discovery...")
        
        session = requests.Session()
        session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
        })

        # Search for engineering colleges in different TN districts
        districts = [
            "Chennai", "Coimbatore", "Madurai", "Tiruchirappalli", "Salem",
            "Tirunelveli", "Vellore", "Erode", "Thanjavur", "Kanchipuram",
            "Dindigul", "Thoothukudi", "Sivakasi", "Karur", "Namakkal",
            "Tirupur", "Krishnagiri", "Dharmapuri", "Villupuram", "Cuddalore",
            "Nagapattinam", "Perambalur", "Ariyalur", "Pudukkottai",
            "Ramanathapuram", "Virudhunagar", "Theni", "Tiruvannamalai",
            "Kanyakumari", "Nilgiris", "Sriperumbudur", "Chengalpattu",
            "Tiruvallur", "Ranipet",
        ]

        for district in districts:
            search_urls = [
                f"https://www.careers360.com/colleges?q=engineering+colleges+in+{quote_plus(district)}+tamil+nadu",
                f"https://engineering.careers360.com/colleges/list-of-engineering-colleges-in-{district.lower().replace(' ', '-')}",
                f"https://www.careers360.com/colleges/engineering-colleges-in-{district.lower().replace(' ', '-')}",
            ]

            for search_url in search_urls:
                try:
                    resp = session.get(search_url, timeout=10)
                    if resp.status_code == 200:
                        soup = BeautifulSoup(resp.text, "lxml")
                        links = self._extract_college_links(soup)
                        with self._lock:
                            self.found_urls.update(links)
                except Exception:
                    continue

            time.sleep(0.3)

        logger.info(f"  After search-based discovery: {len(self.found_urls)} total")

    def _add_seed_colleges(self):
        """Add comprehensive seed list of known TN engineering colleges."""
        with self._lock:
            self.found_urls.update(SEED_COLLEGES)
        logger.info(f"  After adding seed colleges: {len(self.found_urls)} total")


# ──────────────────────────────────────────────────────────────
# PHASE 2: THREADED DETAIL SCRAPER
# ──────────────────────────────────────────────────────────────

class DetailParser:
    """Stateless parser methods — safe for concurrent use."""

    @staticmethod
    def parse_overview(soup: BeautifulSoup) -> Dict:
        data = {}
        h1 = soup.find("h1")
        data["college_name"] = h1.get_text(strip=True) if h1 else ""

        meta_desc = soup.find("meta", attrs={"name": "description"})
        data["meta_description"] = meta_desc.get("content", "") if meta_desc else ""

        data["highlights"] = DetailParser._extract_kv_tables(soup)
        data["about"] = DetailParser._find_section(soup, ["About", "Overview", "Introduction"])
        data["contact"] = DetailParser._extract_contact(soup)
        data["important_dates"] = DetailParser._extract_dates(soup)
        data["accreditations"] = DetailParser._find_section(soup, ["Accreditation", "Approvals", "Recognition"])
        data["rankings_overview"] = DetailParser._find_section(soup, ["Ranking", "Rankings"])
        data["stats"] = DetailParser._extract_stats(soup)
        data["full_text"] = DetailParser._get_clean_text(soup)

        return data

    @staticmethod
    def parse_courses_fees(soup: BeautifulSoup) -> Dict:
        data = {"courses": [], "fees_tables": []}

        course_containers = soup.find_all(
            ["div", "tr", "li", "a"],
            class_=re.compile(r"course|program|degree|fee", re.I)
        )

        seen_names = set()
        for container in course_containers:
            course = {}
            name_elem = container.find(["h3", "h4", "h5", "a", "strong", "b"])
            name = name_elem.get_text(strip=True) if name_elem else ""
            if not name or name in seen_names:
                continue
            seen_names.add(name)
            course["name"] = name

            text = container.get_text()
            duration_match = re.search(r'(\d+)\s*(years?|months?|semesters?)', text, re.I)
            course["duration"] = duration_match.group(0) if duration_match else ""

            fees_match = re.search(r'[\u20b9]?\s*[\d,.]+ ?\s*(lakh|lakhs?|crore|L|K|per annum|p\.a\.|total)', text, re.I)
            course["fees"] = fees_match.group(0) if fees_match else ""

            elig_match = re.search(r'(eligibility|criteria)[:\s]*(.*?)(?:\n|$)', text, re.I)
            course["eligibility"] = elig_match.group(2).strip()[:300] if elig_match else ""

            data["courses"].append(course)

        data["fees_tables"] = DetailParser._extract_all_tables(soup)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_cutoff(soup: BeautifulSoup) -> Dict:
        data = {"cutoff_tables": [], "cutoff_info": [], "year_wise_sections": []}

        data["cutoff_tables"] = DetailParser._extract_all_tables(soup)

        exams = ["JEE Main", "JEE Advanced", "TNEA", "TANCET", "GATE", "CAT", "NEET"]
        for exam in exams:
            section = DetailParser._find_section(soup, [exam])
            if section:
                data["cutoff_info"].append({"exam": exam, "details": section[:2000]})

        year_headings = soup.find_all(["h2", "h3", "h4", "h5"], string=re.compile(r'20\d{2}'))
        for ys in year_headings:
            content = []
            for sib in ys.find_next_siblings():
                if sib.name in ["h2", "h3", "h4", "h5"]:
                    break
                content.append(sib.get_text(separator="\n", strip=True))
            data["year_wise_sections"].append({
                "heading": ys.get_text(strip=True),
                "content": "\n".join(content)[:2000]
            })

        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_admission(soup: BeautifulSoup) -> Dict:
        data = {}
        data["admission_process"] = DetailParser._find_section(
            soup, ["Admission Process", "How to Apply", "Application Process"]
        )
        data["eligibility"] = DetailParser._find_section(
            soup, ["Eligibility", "Eligibility Criteria", "Who Can Apply"]
        )
        data["documents"] = DetailParser._find_section(
            soup, ["Documents", "Required Documents", "Documents Required"]
        )
        data["dates_deadlines"] = DetailParser._extract_dates(soup)

        text = soup.get_text()
        fee_match = re.search(r'application\s*fee[:\s]*([\u20b9]?\s*[\d,]+)', text, re.I)
        data["application_fee"] = fee_match.group(1) if fee_match else ""

        data["selection_criteria"] = DetailParser._find_section(
            soup, ["Selection Criteria", "Selection Process", "Merit List"]
        )
        data["entrance_exams"] = DetailParser._find_section(
            soup, ["Entrance Exam", "Accepted Exams", "Entrance Test"]
        )
        data["reservation"] = DetailParser._find_section(
            soup, ["Reservation", "Quota", "Seat Matrix"]
        )
        data["tables"] = DetailParser._extract_all_tables(soup)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_placement(soup: BeautifulSoup) -> Dict:
        data = {}
        data["statistics"] = DetailParser._find_section(
            soup, ["Placement Statistics", "Placement Highlights", "Placement Record"]
        )
        data["top_recruiters"] = DetailParser._find_section(
            soup, ["Top Recruiters", "Recruiters", "Companies"]
        )

        text = soup.get_text()
        salary_matches = re.findall(
            r'(highest|average|median|lowest|minimum|maximum)\s*(?:package|salary|CTC)[:\s]*([\u20b9]?\s*[\d,.]+\s*(?:LPA|lakh|lakhs?|crore|CPA)?)',
            text, re.I
        )
        data["salary_info"] = [{"type": s[0], "amount": s[1]} for s in salary_matches]

        data["tables"] = DetailParser._extract_all_tables(soup)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_scholarship(soup: BeautifulSoup) -> Dict:
        data = {}
        data["scholarships"] = DetailParser._find_section(
            soup, ["Scholarship", "Financial Aid", "Fee Waiver"]
        )
        data["tables"] = DetailParser._extract_all_tables(soup)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_ranking(soup: BeautifulSoup) -> Dict:
        data = {}
        data["rankings"] = DetailParser._find_section(
            soup, ["NIRF", "Ranking", "Rankings", "QS", "THE", "NAAC"]
        )
        data["tables"] = DetailParser._extract_all_tables(soup)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_hostel(soup: BeautifulSoup) -> Dict:
        data = {}
        data["hostel_info"] = DetailParser._find_section(soup, ["Hostel", "Accommodation"])
        data["hostel_fees"] = DetailParser._find_section(soup, ["Hostel Fee", "Hostel Charges"])
        data["facilities"] = DetailParser._find_section(soup, ["Facilities", "Amenities"])
        data["tables"] = DetailParser._extract_all_tables(soup)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_reviews(soup: BeautifulSoup) -> Dict:
        data = {"reviews": []}
        containers = soup.find_all("div", class_=re.compile(r"review|testimonial|feedback", re.I))
        for c in containers[:50]:
            review = {}
            rating = c.find(class_=re.compile(r"rating|star|score", re.I))
            review["rating"] = rating.get_text(strip=True) if rating else ""
            review["text"] = c.get_text(separator=" ", strip=True)[:1000]
            if review["text"]:
                data["reviews"].append(review)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_faculty(soup: BeautifulSoup) -> Dict:
        data = {"faculty_members": []}
        cards = soup.find_all(["div", "li", "tr"], class_=re.compile(r"faculty|professor|teacher", re.I))
        for card in cards[:100]:
            name = card.find(["h3", "h4", "h5", "strong", "a"])
            member = {
                "name": name.get_text(strip=True) if name else "",
                "details": card.get_text(separator=" | ", strip=True)[:500]
            }
            if member["name"]:
                data["faculty_members"].append(member)
        data["full_text"] = DetailParser._get_clean_text(soup)
        return data

    @staticmethod
    def parse_generic(soup: BeautifulSoup) -> Dict:
        return {
            "tables": DetailParser._extract_all_tables(soup),
            "full_text": DetailParser._get_clean_text(soup)
        }

    # ── Helper methods ──

    @staticmethod
    def _extract_kv_tables(soup: BeautifulSoup) -> Dict:
        kv = {}
        for table in soup.find_all("table"):
            for row in table.find_all("tr"):
                cells = row.find_all(["td", "th"])
                if len(cells) >= 2:
                    key = cells[0].get_text(strip=True)
                    val = cells[1].get_text(strip=True)
                    if key and val and len(key) < 100:
                        kv[key] = val

        for dl in soup.find_all("dl"):
            dts = dl.find_all("dt")
            dds = dl.find_all("dd")
            for dt, dd in zip(dts, dds):
                kv[dt.get_text(strip=True)] = dd.get_text(strip=True)

        return kv

    @staticmethod
    def _find_section(soup: BeautifulSoup, headings: List[str]) -> str:
        for heading_text in headings:
            for tag in ["h1", "h2", "h3", "h4", "h5", "h6"]:
                heading = soup.find(tag, string=re.compile(re.escape(heading_text), re.I))
                if heading:
                    parts = []
                    for sib in heading.find_next_siblings():
                        if sib.name in ["h1", "h2", "h3", "h4", "h5", "h6"]:
                            break
                        parts.append(sib.get_text(separator="\n", strip=True))
                    result = "\n".join(parts)
                    if result:
                        return result[:5000]
        return ""

    @staticmethod
    def _extract_contact(soup: BeautifulSoup) -> Dict:
        contact = {}
        text = soup.get_text()
        phones = re.findall(r'(?:\+91[\-\s]?)?[6-9]\d{9}|(?:0\d{2,4}[\-\s]?\d{6,8})', text)
        contact["phones"] = list(set(phones))[:5]
        emails = re.findall(r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}', text)
        contact["emails"] = list(set(emails))[:5]
        websites = re.findall(r'(?:www\.)[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}', text)
        contact["websites"] = list(set(websites))[:3]
        return contact

    @staticmethod
    def _extract_dates(soup: BeautifulSoup) -> List[Dict]:
        dates = []
        text = soup.get_text()
        patterns = re.findall(
            r'((?:Application|Registration|Exam|Result|Counselling|Admission|Last Date|Deadline|'
            r'Interview|Selection|Reporting)[^:.\n]*)[:\-\u2013]\s*'
            r'(\d{1,2}[\s\-/]\w+[\s\-/]\d{2,4}|\w+\s+\d{1,2},?\s*\d{4}|\d{1,2}/\d{1,2}/\d{2,4})',
            text, re.I
        )
        for event, date in patterns[:30]:
            dates.append({"event": event.strip(), "date": date.strip()})
        return dates

    @staticmethod
    def _extract_stats(soup: BeautifulSoup) -> Dict:
        stats = {}
        text = soup.get_text()
        patterns = {
            "established": r'(?:established|founded|started)\s*(?:in)?\s*(\d{4})',
            "campus_area": r'(\d+[\d,.]*)\s*(?:acres?|hectares?)',
            "students": r'(\d[\d,]+)\+?\s*(?:students?|scholars?)',
            "faculty_count": r'(\d[\d,]+)\+?\s*(?:faculty|professors?)',
            "courses_count": r'(\d+)\+?\s*(?:courses?|programs?)',
            "placement_rate": r'(\d+(?:\.\d+)?)\s*%\s*(?:placement|placed)',
        }
        for key, pattern in patterns.items():
            match = re.search(pattern, text, re.I)
            if match:
                stats[key] = match.group(1)
        return stats

    @staticmethod
    def _extract_all_tables(soup: BeautifulSoup) -> List[Dict]:
        tables_data = []
        for i, table in enumerate(soup.find_all("table")[:15]):
            info = {"index": i, "headers": [], "rows": []}
            caption = table.find("caption")
            info["caption"] = caption.get_text(strip=True) if caption else ""

            prev_h = table.find_previous(["h2", "h3", "h4", "h5"])
            info["section_heading"] = prev_h.get_text(strip=True) if prev_h else ""

            thead = table.find("thead")
            if thead:
                info["headers"] = [c.get_text(strip=True) for c in thead.find_all(["th", "td"])]

            tbody = table.find("tbody") or table
            for row in tbody.find_all("tr")[:80]:
                cells = [c.get_text(strip=True) for c in row.find_all(["td", "th"])]
                if cells and any(cells):
                    info["rows"].append(cells)

            if info["rows"]:
                tables_data.append(info)
        return tables_data

    @staticmethod
    def _get_clean_text(soup: BeautifulSoup) -> str:
        for tag in soup(["script", "style", "nav", "footer", "header", "noscript", "iframe"]):
            tag.decompose()
        main = soup.find("main") or soup.find("div", class_=re.compile(r"content|main|article", re.I))
        text = (main or soup).get_text(separator="\n", strip=True)
        lines = [l.strip() for l in text.split("\n") if l.strip()]
        return "\n".join(lines)[:20000]


class ThreadedDetailScraper:
    """Scrapes college details using a thread pool."""

    PARSERS = {
        "overview": DetailParser.parse_overview,
        "courses_fees": DetailParser.parse_courses_fees,
        "cutoff": DetailParser.parse_cutoff,
        "admission": DetailParser.parse_admission,
        "placement": DetailParser.parse_placement,
        "scholarship": DetailParser.parse_scholarship,
        "ranking": DetailParser.parse_ranking,
        "hostel": DetailParser.parse_hostel,
        "reviews": DetailParser.parse_reviews,
        "faculty": DetailParser.parse_faculty,
    }

    def __init__(self, driver_pool: DriverPool, checkpoint: CheckpointManager, batch_size: int):
        self.driver_pool = driver_pool
        self.checkpoint = checkpoint
        self.batch_size = batch_size
        self.results = []
        self._results_lock = Lock()
        self._progress_lock = Lock()
        self._scraped_count = 0
        self._failed_count = 0
        self._total = 0

    def scrape_all(self, college_urls: List[str]) -> List[Dict]:
        """Scrape all colleges using thread pool."""
        # Filter already scraped
        pending = [u for u in college_urls if not self.checkpoint.is_college_scraped(u)]
        self._total = len(college_urls)

        # Load already scraped data
        already_scraped = []
        for url in college_urls:
            if self.checkpoint.is_college_scraped(url):
                path = get_college_json_path(url)
                if path.exists():
                    try:
                        with open(path, "r", encoding="utf-8") as f:
                            already_scraped.append(json.load(f))
                    except Exception:
                        pending.append(url)  # Re-scrape if can't load

        logger.info(f"Already scraped: {len(already_scraped)}, Pending: {len(pending)}")
        self.results = already_scraped
        self._scraped_count = len(already_scraped)

        if not pending:
            logger.info("All colleges already scraped!")
            return self.results

        logger.info(f"Starting threaded scraping with batch_size={self.batch_size}")

        # Process in batches
        for batch_start in range(0, len(pending), self.batch_size):
            batch = pending[batch_start:batch_start + self.batch_size]
            batch_num = (batch_start // self.batch_size) + 1
            total_batches = (len(pending) + self.batch_size - 1) // self.batch_size

            logger.info(f"\n--- Batch {batch_num}/{total_batches} ({len(batch)} colleges) ---")

            with ThreadPoolExecutor(max_workers=self.batch_size) as executor:
                futures = {}
                for url in batch:
                    future = executor.submit(self._scrape_single_college, url)
                    futures[future] = url

                for future in as_completed(futures):
                    url = futures[future]
                    try:
                        college_data = future.result()
                        if college_data:
                            with self._results_lock:
                                self.results.append(college_data)
                    except Exception as e:
                        logger.error(f"  Thread error for {url}: {str(e)[:80]}")
                        self.checkpoint.mark_college_failed(url, str(e))
                        with self._progress_lock:
                            self._failed_count += 1

            # Progress report after each batch
            logger.info(
                f"  Batch {batch_num} complete. "
                f"Progress: {self._scraped_count}/{self._total} scraped, "
                f"{self._failed_count} failed"
            )

        return self.results

    def _scrape_single_college(self, college_url: str) -> Optional[Dict]:
        """Scrape all pages for one college (runs in a thread)."""
        driver = self.driver_pool.get_driver()
        
        try:
            college_data = {
                "url": college_url,
                "scraped_at": str(datetime.now()),
                "pages": {}
            }

            for page_name, suffix in PAGE_SUFFIXES.items():
                full_url = college_url.rstrip("/") + suffix
                
                try:
                    if not safe_get(driver, full_url):
                        college_data["pages"][page_name] = {"error": "Failed to load", "url": full_url}
                        continue

                    scroll_to_bottom(driver, pause=1.0)
                    page_source = driver.page_source

                    # Save raw HTML
                    url_hash = hashlib.md5(full_url.encode()).hexdigest()[:10]
                    html_path = RAW_HTML_DIR / f"{url_hash}_{page_name}.html"
                    with open(html_path, "w", encoding="utf-8") as f:
                        f.write(page_source)

                    soup = BeautifulSoup(page_source, "lxml")
                    parser = self.PARSERS.get(page_name, DetailParser.parse_generic)
                    page_data = parser(soup)
                    page_data["url"] = full_url
                    college_data["pages"][page_name] = page_data

                except Exception as e:
                    college_data["pages"][page_name] = {"error": str(e), "url": full_url}

                random_delay(0.5, 1.5)

            # Build structured data
            college_data["structured"] = self._build_structured(college_data)

            # Save to JSON file
            json_path = get_college_json_path(college_url)
            with open(json_path, "w", encoding="utf-8") as f:
                json.dump(college_data, f, indent=2, ensure_ascii=False, default=str)

            self.checkpoint.mark_college_scraped(college_url)

            with self._progress_lock:
                self._scraped_count += 1
                name = college_data["structured"].get("name", "Unknown")
                logger.info(
                    f"  [OK] ({self._scraped_count}/{self._total}) {name}"
                )

            return college_data

        except Exception as e:
            logger.error(f"  [FAIL] {college_url}: {str(e)[:80]}")
            self.checkpoint.mark_college_failed(college_url, str(e))
            with self._progress_lock:
                self._failed_count += 1
            return None

        finally:
            self.driver_pool.return_driver(driver)

    def _build_structured(self, college_data: Dict) -> Dict:
        """Build clean structured data from all pages."""
        pages = college_data.get("pages", {})
        s = {}

        ov = pages.get("overview", {})
        s["name"] = ov.get("college_name", "")
        s["about"] = ov.get("about", "")[:2000]
        s["highlights"] = ov.get("highlights", {})
        s["contact"] = ov.get("contact", {})
        s["stats"] = ov.get("stats", {})
        s["accreditations"] = ov.get("accreditations", "")
        s["rankings_overview"] = ov.get("rankings_overview", "")

        cf = pages.get("courses_fees", {})
        s["courses"] = cf.get("courses", [])
        s["fees_tables"] = cf.get("fees_tables", [])

        adm = pages.get("admission", {})
        s["admission"] = {
            "process": adm.get("admission_process", ""),
            "eligibility": adm.get("eligibility", ""),
            "documents_required": adm.get("documents", ""),
            "dates_deadlines": adm.get("dates_deadlines", []),
            "application_fee": adm.get("application_fee", ""),
            "selection_criteria": adm.get("selection_criteria", ""),
            "entrance_exams": adm.get("entrance_exams", ""),
            "reservation": adm.get("reservation", ""),
        }

        co = pages.get("cutoff", {})
        s["cutoff"] = {
            "tables": co.get("cutoff_tables", []),
            "exam_wise": co.get("cutoff_info", []),
            "year_wise": co.get("year_wise_sections", []),
        }

        pl = pages.get("placement", {})
        s["placement"] = {
            "statistics": pl.get("statistics", ""),
            "top_recruiters": pl.get("top_recruiters", ""),
            "salary_info": pl.get("salary_info", []),
        }

        sc = pages.get("scholarship", {})
        s["scholarships"] = sc.get("scholarships", "")

        ho = pages.get("hostel", {})
        s["hostel"] = {
            "info": ho.get("hostel_info", ""),
            "fees": ho.get("hostel_fees", ""),
            "facilities": ho.get("facilities", ""),
        }

        rk = pages.get("ranking", {})
        s["rankings_detailed"] = rk.get("rankings", "")

        rv = pages.get("reviews", {})
        s["reviews_summary"] = {
            "count": len(rv.get("reviews", [])),
            "sample": rv.get("reviews", [])[:5],
        }

        return s


# ──────────────────────────────────────────────────────────────
# PHASE 3: DATA EXPORT
# ──────────────────────────────────────────────────────────────

class DataExporter:
    """Exports scraped data into multiple formats."""

    def __init__(self, output_dir: Path):
        self.output_dir = output_dir

    def export_all(self, all_colleges: List[Dict]):
        logger.info("=" * 60)
        logger.info("PHASE 3: Exporting data")
        logger.info("=" * 60)

        self._export_master_json(all_colleges)
        self._export_summary_csv(all_colleges)
        self._export_courses_csv(all_colleges)
        self._export_admissions_csv(all_colleges)
        self._export_cutoffs_csv(all_colleges)
        self._export_placements_csv(all_colleges)
        self._export_genai_jsonl(all_colleges)
        self._export_qa_pairs(all_colleges)

        logger.info("All exports complete!")

    def _export_master_json(self, data: List[Dict]):
        fp = self.output_dir / "master_database.json"
        with open(fp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False, default=str)
        logger.info(f"  master_database.json ({len(data)} colleges)")

    def _export_summary_csv(self, data: List[Dict]):
        fp = self.output_dir / "colleges_summary.csv"
        rows = []
        for c in data:
            s = c.get("structured", {})
            rows.append({
                "name": s.get("name", ""),
                "url": c.get("url", ""),
                "about": s.get("about", "")[:500],
                "established": s.get("stats", {}).get("established", ""),
                "campus_area": s.get("stats", {}).get("campus_area", ""),
                "students": s.get("stats", {}).get("students", ""),
                "faculty_count": s.get("stats", {}).get("faculty_count", ""),
                "accreditations": s.get("accreditations", "")[:200],
                "rankings": s.get("rankings_overview", "")[:200],
                "emails": ", ".join(s.get("contact", {}).get("emails", [])),
                "phones": ", ".join(s.get("contact", {}).get("phones", [])),
                "websites": ", ".join(s.get("contact", {}).get("websites", [])),
                "num_courses": len(s.get("courses", [])),
                "admission_eligibility": s.get("admission", {}).get("eligibility", "")[:300],
                "entrance_exams": s.get("admission", {}).get("entrance_exams", "")[:200],
                "application_fee": s.get("admission", {}).get("application_fee", ""),
                "scholarships": s.get("scholarships", "")[:300],
            })
        pd.DataFrame(rows).to_csv(fp, index=False, encoding="utf-8-sig")
        logger.info(f"  colleges_summary.csv ({len(rows)} rows)")

    def _export_courses_csv(self, data: List[Dict]):
        fp = self.output_dir / "courses_fees.csv"
        rows = []
        for c in data:
            s = c.get("structured", {})
            name = s.get("name", "")
            for course in s.get("courses", []):
                rows.append({
                    "college": name,
                    "url": c.get("url", ""),
                    "course": course.get("name", ""),
                    "duration": course.get("duration", ""),
                    "fees": course.get("fees", ""),
                    "eligibility": course.get("eligibility", ""),
                })
        pd.DataFrame(rows).to_csv(fp, index=False, encoding="utf-8-sig")
        logger.info(f"  courses_fees.csv ({len(rows)} rows)")

    def _export_admissions_csv(self, data: List[Dict]):
        fp = self.output_dir / "admissions.csv"
        rows = []
        for c in data:
            s = c.get("structured", {})
            adm = s.get("admission", {})
            rows.append({
                "college": s.get("name", ""),
                "url": c.get("url", ""),
                "process": adm.get("process", "")[:2000],
                "eligibility": adm.get("eligibility", "")[:2000],
                "documents": adm.get("documents_required", "")[:2000],
                "app_fee": adm.get("application_fee", ""),
                "selection": adm.get("selection_criteria", "")[:1000],
                "exams": adm.get("entrance_exams", "")[:500],
                "reservation": adm.get("reservation", "")[:500],
                "deadlines": json.dumps(adm.get("dates_deadlines", []), default=str),
            })
        pd.DataFrame(rows).to_csv(fp, index=False, encoding="utf-8-sig")
        logger.info(f"  admissions.csv ({len(rows)} rows)")

    def _export_cutoffs_csv(self, data: List[Dict]):
        fp = self.output_dir / "cutoffs.csv"
        rows = []
        for c in data:
            s = c.get("structured", {})
            cutoff = s.get("cutoff", {})
            name = s.get("name", "")
            for ei in cutoff.get("exam_wise", []):
                rows.append({"college": name, "type": "exam", "key": ei.get("exam"), "details": ei.get("details", "")[:2000]})
            for yi in cutoff.get("year_wise", []):
                rows.append({"college": name, "type": "year", "key": yi.get("heading"), "details": yi.get("content", "")[:2000]})
        pd.DataFrame(rows).to_csv(fp, index=False, encoding="utf-8-sig")
        logger.info(f"  cutoffs.csv ({len(rows)} rows)")

    def _export_placements_csv(self, data: List[Dict]):
        fp = self.output_dir / "placements.csv"
        rows = []
        for c in data:
            s = c.get("structured", {})
            pl = s.get("placement", {})
            rows.append({
                "college": s.get("name", ""),
                "url": c.get("url", ""),
                "statistics": pl.get("statistics", "")[:1000],
                "recruiters": pl.get("top_recruiters", "")[:1000],
                "salary": json.dumps(pl.get("salary_info", []), default=str),
            })
        pd.DataFrame(rows).to_csv(fp, index=False, encoding="utf-8-sig")
        logger.info(f"  placements.csv ({len(rows)} rows)")

    def _export_genai_jsonl(self, data: List[Dict]):
        """Export chunked documents for RAG pipeline."""
        fp = self.output_dir / "genai_training_data.jsonl"
        count = 0

        with open(fp, "w", encoding="utf-8") as f:
            for college in data:
                s = college.get("structured", {})
                name = s.get("name", "") or college.get("url", "")
                pages = college.get("pages", {})
                uid = hashlib.md5(college.get("url", "").encode()).hexdigest()[:8]

                # Structured topic documents
                topics = {
                    "overview": (
                        f"College: {name}\n"
                        f"About: {s.get('about', 'N/A')}\n"
                        f"Established: {s.get('stats', {}).get('established', 'N/A')}\n"
                        f"Accreditations: {s.get('accreditations', 'N/A')}\n"
                        f"Rankings: {s.get('rankings_overview', 'N/A')}\n"
                        f"Highlights: {json.dumps(s.get('highlights', {}), default=str)}"
                    ),
                    "admission": (
                        f"Admission Info for {name}:\n"
                        f"Process: {s.get('admission', {}).get('process', 'N/A')}\n"
                        f"Eligibility: {s.get('admission', {}).get('eligibility', 'N/A')}\n"
                        f"Documents: {s.get('admission', {}).get('documents_required', 'N/A')}\n"
                        f"App Fee: {s.get('admission', {}).get('application_fee', 'N/A')}\n"
                        f"Exams: {s.get('admission', {}).get('entrance_exams', 'N/A')}\n"
                        f"Selection: {s.get('admission', {}).get('selection_criteria', 'N/A')}\n"
                        f"Reservation: {s.get('admission', {}).get('reservation', 'N/A')}\n"
                        f"Deadlines: {json.dumps(s.get('admission', {}).get('dates_deadlines', []), default=str)}"
                    ),
                    "courses_fees": (
                        f"Courses & Fees at {name}:\n"
                        f"Courses: {json.dumps(s.get('courses', []), default=str)}"
                    ),
                    "cutoff": (
                        f"Cutoff Info for {name}:\n"
                        f"Exam-wise: {json.dumps(s.get('cutoff', {}).get('exam_wise', []), default=str)}\n"
                        f"Year-wise: {json.dumps(s.get('cutoff', {}).get('year_wise', []), default=str)}"
                    ),
                    "placement": (
                        f"Placement Info for {name}:\n"
                        f"Stats: {s.get('placement', {}).get('statistics', 'N/A')}\n"
                        f"Recruiters: {s.get('placement', {}).get('top_recruiters', 'N/A')}\n"
                        f"Salary: {json.dumps(s.get('placement', {}).get('salary_info', []), default=str)}"
                    ),
                    "scholarship": f"Scholarships at {name}:\n{s.get('scholarships', 'N/A')}",
                    "hostel": (
                        f"Hostel at {name}:\n"
                        f"Info: {s.get('hostel', {}).get('info', 'N/A')}\n"
                        f"Fees: {s.get('hostel', {}).get('fees', 'N/A')}\n"
                        f"Facilities: {s.get('hostel', {}).get('facilities', 'N/A')}"
                    ),
                    "contact": f"Contact for {name}:\n{json.dumps(s.get('contact', {}), default=str)}",
                }

                for topic, content in topics.items():
                    if content and len(content) > 50:
                        doc = {
                            "id": f"{uid}_{topic}",
                            "college_name": name,
                            "college_url": college.get("url", ""),
                            "topic": topic,
                            "content": content,
                            "metadata": {
                                "state": "Tamil Nadu",
                                "source": "careers360.com",
                                "scraped_at": college.get("scraped_at", ""),
                            }
                        }
                        f.write(json.dumps(doc, ensure_ascii=False, default=str) + "\n")
                        count += 1

                # Raw text chunks for RAG
                for page_name, page_data in pages.items():
                    if not isinstance(page_data, dict):
                        continue
                    full_text = page_data.get("full_text", "")
                    if full_text and len(full_text) > 100:
                        chunks = [full_text[i:i + 2000] for i in range(0, len(full_text), 1800)]
                        for ci, chunk in enumerate(chunks):
                            doc = {
                                "id": f"{uid}_{page_name}_chunk{ci}",
                                "college_name": name,
                                "college_url": college.get("url", ""),
                                "topic": f"{page_name}_raw_chunk_{ci}",
                                "content": chunk,
                                "metadata": {
                                    "state": "Tamil Nadu",
                                    "source": "careers360.com",
                                    "page_type": page_name,
                                    "chunk_index": ci,
                                }
                            }
                            f.write(json.dumps(doc, ensure_ascii=False, default=str) + "\n")
                            count += 1

        logger.info(f"  genai_training_data.jsonl ({count} documents)")

    def _export_qa_pairs(self, data: List[Dict]):
        """
        Generate Q&A pairs for fine-tuning or evaluation.
        These are template-based pairs derived from structured data.
        """
        fp = self.output_dir / "qa_pairs.jsonl"
        count = 0

        with open(fp, "w", encoding="utf-8") as f:
            for college in data:
                s = college.get("structured", {})
                name = s.get("name", "")
                if not name:
                    continue

                qa_templates = []

                # Eligibility questions
                elig = s.get("admission", {}).get("eligibility", "")
                if elig:
                    qa_templates.extend([
                        {
                            "question": f"What is the eligibility criteria for admission to {name}?",
                            "answer": f"The eligibility criteria for {name} is: {elig}"
                        },
                        {
                            "question": f"Am I eligible for {name}?",
                            "answer": f"To determine your eligibility for {name}, here are the criteria: {elig}. Please check if you meet these requirements."
                        },
                        {
                            "question": f"What qualifications do I need for {name}?",
                            "answer": f"For admission to {name}, you need: {elig}"
                        },
                    ])

                # Documents questions
                docs = s.get("admission", {}).get("documents_required", "")
                if docs:
                    qa_templates.extend([
                        {
                            "question": f"What documents are required for admission to {name}?",
                            "answer": f"The documents required for {name} admission are: {docs}"
                        },
                        {
                            "question": f"What should I bring for {name} admission?",
                            "answer": f"For {name} admission, you need the following documents: {docs}"
                        },
                    ])

                # Admission process
                process = s.get("admission", {}).get("process", "")
                if process:
                    qa_templates.extend([
                        {
                            "question": f"How do I apply to {name}?",
                            "answer": f"The admission process for {name} is: {process}"
                        },
                        {
                            "question": f"What is the admission procedure at {name}?",
                            "answer": f"The admission procedure at {name}: {process}"
                        },
                        {
                            "question": f"Step by step, how to get admission in {name}?",
                            "answer": f"Here is the admission process for {name}: {process}"
                        },
                    ])

                # Deadlines
                deadlines = s.get("admission", {}).get("dates_deadlines", [])
                if deadlines:
                    deadlines_text = "; ".join([f"{d.get('event', '')}: {d.get('date', '')}" for d in deadlines])
                    qa_templates.extend([
                        {
                            "question": f"What are the important dates for {name} admission?",
                            "answer": f"Important dates for {name}: {deadlines_text}"
                        },
                        {
                            "question": f"When is the last date to apply for {name}?",
                            "answer": f"Here are the key dates for {name} admission: {deadlines_text}"
                        },
                    ])

                # Application fee
                app_fee = s.get("admission", {}).get("application_fee", "")
                if app_fee:
                    qa_templates.append({
                        "question": f"What is the application fee for {name}?",
                        "answer": f"The application fee for {name} is {app_fee}."
                    })

                # Entrance exams
                exams = s.get("admission", {}).get("entrance_exams", "")
                if exams:
                    qa_templates.extend([
                        {
                            "question": f"Which entrance exams are accepted by {name}?",
                            "answer": f"{name} accepts the following entrance exams: {exams}"
                        },
                        {
                            "question": f"Do I need to write JEE for {name}?",
                            "answer": f"The entrance exams accepted by {name} are: {exams}. Please check if JEE is listed."
                        },
                    ])

                # Courses
                courses = s.get("courses", [])
                if courses:
                    courses_text = "; ".join([
                        f"{c.get('name', '')} ({c.get('duration', 'N/A')}, fees: {c.get('fees', 'N/A')})"
                        for c in courses[:20]
                    ])
                    qa_templates.extend([
                        {
                            "question": f"What courses are offered at {name}?",
                            "answer": f"Courses offered at {name}: {courses_text}"
                        },
                        {
                            "question": f"What is the fee structure at {name}?",
                            "answer": f"Here are the courses and fees at {name}: {courses_text}"
                        },
                    ])

                # Placements
                pl_stats = s.get("placement", {}).get("statistics", "")
                recruiters = s.get("placement", {}).get("top_recruiters", "")
                salary = s.get("placement", {}).get("salary_info", [])
                if pl_stats or recruiters or salary:
                    pl_text = f"Statistics: {pl_stats}. " if pl_stats else ""
                    pl_text += f"Top Recruiters: {recruiters}. " if recruiters else ""
                    if salary:
                        pl_text += "Salary: " + ", ".join([f"{si.get('type')}: {si.get('amount')}" for si in salary])
                    qa_templates.extend([
                        {
                            "question": f"How are the placements at {name}?",
                            "answer": f"Placement information for {name}: {pl_text}"
                        },
                        {
                            "question": f"What is the average salary package at {name}?",
                            "answer": f"Placement details for {name}: {pl_text}"
                        },
                        {
                            "question": f"Which companies recruit from {name}?",
                            "answer": f"Recruitment information for {name}: {pl_text}"
                        },
                    ])

                # About / Overview
                about = s.get("about", "")
                if about:
                    qa_templates.extend([
                        {
                            "question": f"Tell me about {name}.",
                            "answer": f"About {name}: {about}"
                        },
                        {
                            "question": f"What is {name} known for?",
                            "answer": f"Here is an overview of {name}: {about}"
                        },
                    ])

                # Rankings
                rankings = s.get("rankings_overview", "") or s.get("rankings_detailed", "")
                if rankings:
                    qa_templates.append({
                        "question": f"What is the ranking of {name}?",
                        "answer": f"Rankings of {name}: {rankings}"
                    })

                # Hostel
                hostel_info = s.get("hostel", {}).get("info", "")
                hostel_fees = s.get("hostel", {}).get("fees", "")
                if hostel_info or hostel_fees:
                    hostel_text = f"{hostel_info} Fees: {hostel_fees}" if hostel_fees else hostel_info
                    qa_templates.append({
                        "question": f"Does {name} have hostel facilities? What are the fees?",
                        "answer": f"Hostel information for {name}: {hostel_text}"
                    })

                # Scholarships
                scholarships = s.get("scholarships", "")
                if scholarships:
                    qa_templates.append({
                        "question": f"Are there scholarships available at {name}?",
                        "answer": f"Scholarship information for {name}: {scholarships}"
                    })

                # Checklist question
                checklist_parts = []
                if process:
                    checklist_parts.append(f"1. Admission Process: {process[:200]}")
                if elig:
                    checklist_parts.append(f"2. Check Eligibility: {elig[:200]}")
                if exams:
                    checklist_parts.append(f"3. Entrance Exams: {exams[:200]}")
                if deadlines:
                    checklist_parts.append(f"4. Important Dates: {deadlines_text[:200]}")
                if docs:
                    checklist_parts.append(f"5. Prepare Documents: {docs[:200]}")
                if app_fee:
                    checklist_parts.append(f"6. Application Fee: {app_fee}")

                if checklist_parts:
                    qa_templates.append({
                        "question": f"Give me a step-by-step checklist for admission to {name}.",
                        "answer": f"Admission checklist for {name}:\n" + "\n".join(checklist_parts)
                    })

                # Write QA pairs
                for qa in qa_templates:
                    # Skip if answer is too short or just "N/A"
                    if len(qa["answer"]) < 30:
                        continue
                    if qa["answer"].count("N/A") > 3:
                        continue

                    qa_doc = {
                        "college_name": name,
                        "college_url": college.get("url", ""),
                        "question": qa["question"],
                        "answer": qa["answer"][:3000],
                        "metadata": {"state": "Tamil Nadu", "source": "careers360.com"}
                    }
                    f.write(json.dumps(qa_doc, ensure_ascii=False, default=str) + "\n")
                    count += 1

        logger.info(f"  qa_pairs.jsonl ({count} Q&A pairs for GenAI training)")


# ──────────────────────────────────────────────────────────────
# EXPANDED SEED LIST (400+ TN Engineering Colleges)
# ──────────────────────────────────────────────────────────────

SEED_COLLEGES = [
    # IITs, NITs, IIITs
    "https://www.careers360.com/university/indian-institute-of-technology-madras/",
    "https://www.careers360.com/university/national-institute-of-technology-tiruchirappalli/",
    "https://www.careers360.com/university/iiitdm-kancheepuram/",

    # State Universities
    "https://www.careers360.com/university/anna-university-chennai/",
    "https://www.careers360.com/university/bharathiar-university-coimbatore/",
    "https://www.careers360.com/university/bharathidasan-university-tiruchirappalli/",
    "https://www.careers360.com/university/madurai-kamaraj-university-madurai/",
    "https://www.careers360.com/university/manonmaniam-sundaranar-university-tirunelveli/",
    "https://www.careers360.com/university/periyar-university-salem/",

    # Deemed Universities
    "https://www.careers360.com/university/vellore-institute-of-technology/",
    "https://www.careers360.com/university/srm-institute-of-science-and-technology-chennai/",
    "https://www.careers360.com/university/sathyabama-institute-of-science-and-technology-chennai/",
    "https://www.careers360.com/university/amrita-vishwa-vidyapeetham-coimbatore/",
    "https://www.careers360.com/university/sastra-deemed-university-thanjavur/",
    "https://www.careers360.com/university/shanmugha-arts-science-technology-and-research-academy-thanjavur/",
    "https://www.careers360.com/university/hindustan-institute-of-technology-and-science-chennai/",
    "https://www.careers360.com/university/kalasalingam-academy-of-research-and-education-virudhunagar/",
    "https://www.careers360.com/university/karunya-institute-of-technology-and-sciences-coimbatore/",
    "https://www.careers360.com/university/vel-tech-rangarajan-dr-sagunthala-rd-institute-of-science-and-technology-chennai/",
    "https://www.careers360.com/university/saveetha-institute-of-medical-and-technical-sciences-chennai/",
    "https://www.careers360.com/university/crescent-institute-of-science-and-technology-chennai/",
    "https://www.careers360.com/university/karpagam-academy-of-higher-education-coimbatore/",
    "https://www.careers360.com/university/vinayaka-missions-research-foundation-salem/",

    # Top Autonomous / Anna University Affiliated
    "https://www.careers360.com/university/psg-college-of-technology-coimbatore/",
    "https://www.careers360.com/university/ssn-college-of-engineering-chennai/",
    "https://www.careers360.com/university/thiagarajar-college-of-engineering-madurai/",
    "https://www.careers360.com/university/coimbatore-institute-of-technology-coimbatore/",
    "https://www.careers360.com/university/government-college-of-technology-coimbatore/",
    "https://www.careers360.com/university/mepco-schlenk-engineering-college-sivakasi/",
    "https://www.careers360.com/university/kumaraguru-college-of-technology-coimbatore/",
    "https://www.careers360.com/university/kongu-engineering-college-erode/",
    "https://www.careers360.com/university/sri-krishna-college-of-engineering-and-technology-coimbatore/",
    "https://www.careers360.com/university/bannari-amman-institute-of-technology-sathyamangalam/",
    "https://www.careers360.com/university/karpagam-college-of-engineering-coimbatore/",
    "https://www.careers360.com/university/dr-mahalingam-college-of-engineering-and-technology-pollachi/",
    "https://www.careers360.com/university/national-engineering-college-kovilpatti/",
    "https://www.careers360.com/university/kamaraj-college-of-engineering-and-technology-virudhunagar/",
    "https://www.careers360.com/university/easwari-engineering-college-chennai/",
    "https://www.careers360.com/university/st-josephs-college-of-engineering-chennai/",
    "https://www.careers360.com/university/rajalakshmi-engineering-college-chennai/",
    "https://www.careers360.com/university/velammal-engineering-college-chennai/",
    "https://www.careers360.com/university/sri-venkateswara-college-of-engineering-sriperumbudur/",
    "https://www.careers360.com/university/madras-institute-of-technology-chennai/",
    "https://www.careers360.com/university/college-of-engineering-guindy-chennai/",
    "https://www.careers360.com/university/alagappa-college-of-technology-chennai/",

    # Chennai Colleges
    "https://www.careers360.com/university/sairam-engineering-college-chennai/",
    "https://www.careers360.com/university/jeppiaar-engineering-college-chennai/",
    "https://www.careers360.com/university/st-josephs-institute-of-technology-chennai/",
    "https://www.careers360.com/university/saveetha-engineering-college-chennai/",
    "https://www.careers360.com/university/rmk-engineering-college-thiruvallur/",
    "https://www.careers360.com/university/rmk-college-of-engineering-and-technology-thiruvallur/",
    "https://www.careers360.com/university/panimalar-engineering-college-chennai/",
    "https://www.careers360.com/university/prathyusha-engineering-college-thiruvallur/",
    "https://www.careers360.com/university/sri-sairam-institute-of-technology-chennai/",
    "https://www.careers360.com/university/meenakshi-sundararajan-engineering-college-chennai/",
    "https://www.careers360.com/university/loyola-icam-college-of-engineering-and-technology-chennai/",
    "https://www.careers360.com/university/jerusalem-college-of-engineering-chennai/",
    "https://www.careers360.com/university/rajalakshmi-institute-of-technology-chennai/",
    "https://www.careers360.com/university/sri-sivasubramaniya-nadar-college-of-engineering-chennai/",
    "https://www.careers360.com/university/vel-tech-multi-tech-engineering-college-chennai/",
    "https://www.careers360.com/university/dhaanish-ahmed-college-of-engineering-chennai/",
    "https://www.careers360.com/university/misrimal-navajee-munoth-jain-engineering-college-chennai/",
    "https://www.careers360.com/university/st-peters-college-of-engineering-and-technology-chennai/",
    "https://www.careers360.com/university/aarupadai-veedu-institute-of-technology-chennai/",
    "https://www.careers360.com/university/agni-college-of-technology-chennai/",
    "https://www.careers360.com/university/apollo-engineering-college-chennai/",
    "https://www.careers360.com/university/dhanalakshmi-college-of-engineering-chennai/",
    "https://www.careers360.com/university/dmi-college-of-engineering-chennai/",
    "https://www.careers360.com/university/jaya-engineering-college-chennai/",
    "https://www.careers360.com/university/kings-engineering-college-chennai/",
    "https://www.careers360.com/university/kingston-engineering-college-vellore/",
    "https://www.careers360.com/university/madha-engineering-college-chennai/",
    "https://www.careers360.com/university/new-prince-shri-bhavani-college-of-engineering-and-technology-chennai/",
    "https://www.careers360.com/university/prince-dr-k-vasudevan-college-of-engineering-and-technology-chennai/",
    "https://www.careers360.com/university/tagore-engineering-college-chennai/",

    # Coimbatore Colleges
    "https://www.careers360.com/university/sri-ramakrishna-engineering-college-coimbatore/",
    "https://www.careers360.com/university/kct-coimbatore/",
    "https://www.careers360.com/university/amrita-college-of-engineering-and-technology-nagercoil/",
    "https://www.careers360.com/university/info-institute-of-engineering-coimbatore/",
    "https://www.careers360.com/university/psg-institute-of-technology-and-applied-research-coimbatore/",
    "https://www.careers360.com/university/sns-college-of-engineering-coimbatore/",
    "https://www.careers360.com/university/sns-college-of-technology-coimbatore/",
    "https://www.careers360.com/university/rathinam-technical-campus-coimbatore/",
    "https://www.careers360.com/university/nandha-engineering-college-erode/",
    "https://www.careers360.com/university/velalar-college-of-engineering-and-technology-erode/",
    "https://www.careers360.com/university/erode-sengunthar-engineering-college-erode/",

    # Madurai / South TN
    "https://www.careers360.com/university/velammal-college-of-engineering-and-technology-madurai/",
    "https://www.careers360.com/university/sethu-institute-of-technology-virudhunagar/",
    "https://www.careers360.com/university/psna-college-of-engineering-and-technology-dindigul/",
    "https://www.careers360.com/university/aaa-college-of-engineering-and-technology-sivakasi/",
    "https://www.careers360.com/university/fatima-michael-college-of-engineering-and-technology-madurai/",
    "https://www.careers360.com/university/anna-university-regional-campus-madurai/",
    "https://www.careers360.com/university/anna-university-regional-campus-tirunelveli/",
    "https://www.careers360.com/university/anna-university-regional-campus-coimbatore/",
    "https://www.careers360.com/university/national-college-of-engineering-tirunelveli/",
    "https://www.careers360.com/university/francis-xavier-engineering-college-tirunelveli/",
    "https://www.careers360.com/university/st-xaviers-catholic-college-of-engineering-nagercoil/",
    "https://www.careers360.com/university/cape-institute-of-technology-tirunelveli/",
    "https://www.careers360.com/university/government-college-of-engineering-tirunelveli/",
    "https://www.careers360.com/university/government-college-of-engineering-salem/",
    "https://www.careers360.com/university/government-college-of-engineering-thanjavur/",
    "https://www.careers360.com/university/government-college-of-engineering-bargur/",
    "https://www.careers360.com/university/government-college-of-engineering-erode/",
    "https://www.careers360.com/university/government-college-of-engineering-dharmapuri/",
    "https://www.careers360.com/university/government-college-of-engineering-srirangam/",
    "https://www.careers360.com/university/university-college-of-engineering-tindivanam/",
    "https://www.careers360.com/university/university-college-of-engineering-villupuram/",
    "https://www.careers360.com/university/university-college-of-engineering-ariyalur/",
    "https://www.careers360.com/university/university-college-of-engineering-nagercoil/",
    "https://www.careers360.com/university/university-college-of-engineering-ramanathapuram/",
    "https://www.careers360.com/university/university-college-of-engineering-kanchipuram/",
    "https://www.careers360.com/university/university-college-of-engineering-panruti/",
    "https://www.careers360.com/university/university-college-of-engineering-dindigul/",
    "https://www.careers360.com/university/university-college-of-engineering-pattukkottai/",

    # Tiruchirappalli Colleges
    "https://www.careers360.com/university/k-ramakrishnan-college-of-engineering-tiruchirappalli/",
    "https://www.careers360.com/university/k-ramakrishnan-college-of-technology-tiruchirappalli/",
    "https://www.careers360.com/university/m-a-m-college-of-engineering-and-technology-tiruchirappalli/",
    "https://www.careers360.com/university/m-kumarasamy-college-of-engineering-karur/",
    "https://www.careers360.com/university/kongunadu-college-of-engineering-and-technology-tiruchirappalli/",
    "https://www.careers360.com/university/saranathan-college-of-engineering-tiruchirappalli/",

    # Vellore / Kanchipuram
    "https://www.careers360.com/university/vit-university-vellore/",
    "https://www.careers360.com/university/adhiparasakthi-engineering-college-kanchipuram/",
    "https://www.careers360.com/university/sri-muthukumaran-institute-of-technology-chennai/",
    "https://www.careers360.com/university/sri-venkateswaraa-college-of-technology-sriperumbudur/",

    # Others
    "https://www.careers360.com/university/pondicherry-engineering-college-puducherry/",
    "https://www.careers360.com/university/manakula-vinayagar-institute-of-technology-puducherry/",
    "https://www.careers360.com/university/rajiv-gandhi-college-of-engineering-and-technology-puducherry/",
    "https://www.careers360.com/university/perunthalaivar-kamarajar-institute-of-engineering-and-technology-puducherry/",
]


# ──────────────────────────────────────────────────────────────
# MAIN ORCHESTRATOR
# ──────────────────────────────────────────────────────────────

class TNCollegeScraperV2:
    """Main orchestrator with threading support."""

    def __init__(self, batch_size: int = BATCH_SIZE):
        self.batch_size = batch_size
        self.checkpoint = CheckpointManager(CHECKPOINT_FILE)
        self.driver_pool = None

    def run(self):
        start_time = datetime.now()
        logger.info("=" * 70)
        logger.info("TAMIL NADU ENGINEERING COLLEGES SCRAPER v2.0")
        logger.info(f"Started: {start_time}")
        logger.info(f"Batch size: {self.batch_size}")
        logger.info(f"Max concurrent drivers: {min(self.batch_size, MAX_DRIVERS)}")
        logger.info("=" * 70)

        pool_size = min(self.batch_size, MAX_DRIVERS)

        try:
            # Create driver pool
            self.driver_pool = DriverPool(pool_size=pool_size, headless=HEADLESS)

            # PHASE 1: Discover colleges
            discovery = CollegeDiscovery(self.checkpoint, self.driver_pool)
            all_urls = discovery.discover_all()

            # De-duplicate
            all_urls = list(dict.fromkeys(all_urls))
            logger.info(f"\nTotal unique colleges to scrape: {len(all_urls)}")

            # PHASE 2: Scrape details (threaded)
            logger.info("=" * 60)
            logger.info("PHASE 2: Scraping college details (threaded)")
            logger.info("=" * 60)

            detail_scraper = ThreadedDetailScraper(
                self.driver_pool, self.checkpoint, self.batch_size
            )
            all_data = detail_scraper.scrape_all(all_urls)

            # PHASE 3: Export
            exporter = DataExporter(OUTPUT_DIR)
            exporter.export_all(all_data)

            # Final report
            end_time = datetime.now()
            duration = end_time - start_time

            logger.info("\n" + "=" * 70)
            logger.info("SCRAPING COMPLETE - FINAL REPORT")
            logger.info("=" * 70)
            logger.info(f"  Total colleges discovered: {len(all_urls)}")
            logger.info(f"  Successfully scraped:      {len(all_data)}")
            logger.info(f"  Duration:                  {duration}")
            logger.info(f"  Output directory:          {OUTPUT_DIR.absolute()}")
            logger.info("")
            logger.info("Output Files:")
            for fp in sorted(OUTPUT_DIR.glob("*.*")):
                if fp.is_file():
                    size_mb = fp.stat().st_size / (1024 * 1024)
                    logger.info(f"  {fp.name:45s} ({size_mb:.2f} MB)")
            logger.info("=" * 70)

            # Show failed
            failed = self.checkpoint.data.get("failed_colleges", [])
            if failed:
                logger.info(f"\n[WARN] {len(failed)} colleges failed. Rerun to retry.")

        except KeyboardInterrupt:
            logger.info("\n\n[WARN] Interrupted! Progress saved. Rerun to resume.")
        except Exception as e:
            logger.error(f"\n\n[FAIL] Fatal error: {e}", exc_info=True)
        finally:
            if self.driver_pool:
                self.driver_pool.shutdown()


# ──────────────────────────────────────────────────────────────
# ENTRY POINT
# ──────────────────────────────────────────────────────────────
def main():
    import argparse

    # Read current global values for defaults
    current_batch = BATCH_SIZE
    current_headless = HEADLESS

    parser = argparse.ArgumentParser(
        description="TN Engineering Colleges Scraper v2.0 (Threaded)"
    )
    parser.add_argument("--mode", choices=["full", "export-only", "seed-only"],
                        default="full", help="Scraping mode")
    parser.add_argument("--batch-size", type=int, default=current_batch,
                        help=f"Concurrent threads (default: {current_batch})")
    parser.add_argument("--no-headless", action="store_true",
                        help="Show browser windows (debug)")
    parser.add_argument("--use-seed", action="store_true",
                        help="Include seed college list")
    parser.add_argument("--reset", action="store_true",
                        help="Reset checkpoint and start fresh")

    args = parser.parse_args()

    # Instead of global, modify the module-level variables via globals()
    if args.no_headless:
        globals()['HEADLESS'] = False
    globals()['BATCH_SIZE'] = args.batch_size

    if args.reset:
        if CHECKPOINT_FILE.exists():
            CHECKPOINT_FILE.unlink()
        logger.info("Checkpoint reset.")

    if args.mode == "seed-only":
        cp = CheckpointManager(CHECKPOINT_FILE)
        cp.add_college_links(SEED_COLLEGES)
        logger.info(f"Added {len(SEED_COLLEGES)} seed colleges")
        return

    if args.mode == "export-only":
        all_data = []
        for jf in COLLEGE_JSON_DIR.glob("*.json"):
            try:
                with open(jf, "r", encoding="utf-8") as f:
                    all_data.append(json.load(f))
            except Exception as e:
                logger.error(f"Error loading {jf}: {e}")
        if all_data:
            DataExporter(OUTPUT_DIR).export_all(all_data)
        else:
            logger.error("No data found!")
        return

    if args.use_seed:
        cp = CheckpointManager(CHECKPOINT_FILE)
        cp.add_college_links(SEED_COLLEGES)

    scraper = TNCollegeScraperV2(batch_size=args.batch_size)
    scraper.run()


if __name__ == "__main__":
    main()                                                      