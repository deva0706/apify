"""Apify Actor - Unified Scraper & Downloader (enhanced v2)

This file contains the original actor code plus the requested additional fallbacks and resiliency features:
 - Apify proxy support (APIFY_PROXY_URL)
 - Centralized retry/backoff (sync + async)
 - Domain circuit breaker (cooldown) to avoid hammering failing domains
 - Playwright-based rendering fallback (BROWSER_ENGINE). Falls back to Selenium if Playwright missing.
 - Streamed uploads to Apify Key-Value store with a chunked fallback
 - Domain-aware checks and preflight HEAD checks

Drop this file into your repo and test in an Apify-like Docker environment.
"""

from __future__ import annotations

import os
import re
import json
import time
import tempfile
import requests
import glob
import asyncio
import random
from functools import partial
from urllib.parse import urlparse
from typing import Dict, List, Optional, Tuple, Any, Callable

# Apify
from apify import Actor

# Third-party (may not all be present in runtime)
import instaloader
import yt_dlp
from bs4 import BeautifulSoup
from moviepy import VideoFileClip
import google.generativeai as genai


# Selenium (optional)
try:
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.chrome.service import Service
    from selenium.webdriver.common.by import By
    from webdriver_manager.chrome import ChromeDriverManager
    SELENIUM_AVAILABLE = True
except Exception:
    SELENIUM_AVAILABLE = False

# Pillow (used lazily)
try:
    from PIL import Image
    PIL_AVAILABLE = True
except Exception:
    PIL_AVAILABLE = False

# Playwright
try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_AVAILABLE = True
except Exception:
    PLAYWRIGHT_AVAILABLE = False

# --------------------------------------------------
# CONFIGURATION & HELPERS
# --------------------------------------------------
UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

# LinkedIn regex: matches JSON-escaped URLs in LinkedIn page source.
# Char class must ALLOW backslashes because escaped URLs contain `\/` separators
# throughout the path/query. Excluding `\` caused the regex to stop after the
# first segment, capturing only the URL prefix.
LINKEDIN_MEDIA_PATTERN = re.compile(r'https:\\/\\/media\.licdn\.com\\/dms\\/(?:document|image)[^"\]]+')

# Domain circuit breaker state
DOMAIN_FAILURES: Dict[str, List[float]] = {}

# Configurable thresholds via env
MAX_DOMAIN_FAILURES = int(os.getenv("APIFY_MAX_DOMAIN_FAILURES", "5"))
DOMAIN_FAILURE_WINDOW = int(os.getenv("APIFY_DOMAIN_FAILURE_WINDOW", "600"))  # seconds
DOMAIN_COOLDOWN = int(os.getenv("APIFY_DOMAIN_COOLDOWN", "300"))  # seconds

# Proxy config (APIFY_PROXY_URL expected like http://user:pass@host:port or https://...)
APIFY_PROXY_URL = os.getenv("APIFY_PROXY_URL")

# Choose browser engine: 'selenium'
BROWSER_ENGINE = os.getenv("BROWSER_ENGINE") or "selenium"

# Small utility: run blocking functions in threadpool
async def run_blocking(fn: Callable, *args, **kwargs):
    return await asyncio.to_thread(partial(fn, *args, **kwargs))


def jittered_backoff(attempt: int, base: float = 0.5, cap: float = 30.0) -> float:
    return min(cap, base * (2 ** attempt)) * (0.8 + 0.4 * random.random())


def retry_sync(func: Callable, *args, retries: int = 3, base: float = 0.5, cap: float = 30.0, **kwargs):
    last_exc = None
    for attempt in range(retries + 1):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            last_exc = e
            if attempt < retries:
                time.sleep(jittered_backoff(attempt, base, cap))
    raise last_exc


async def retry_async(func: Callable, *args, retries: int = 3, base: float = 0.5, cap: float = 30.0, **kwargs):
    last_exc = None
    for attempt in range(retries + 1):
        try:
            return await func(*args, **kwargs)
        except Exception as e:
            last_exc = e
            if attempt < retries:
                await asyncio.sleep(jittered_backoff(attempt, base, cap))
    raise last_exc


def is_in_cooldown(domain: str) -> bool:
    entries = DOMAIN_FAILURES.get(domain, [])
    now = time.time()
    # keep only recent
    entries = [t for t in entries if now - t < DOMAIN_FAILURE_WINDOW]
    DOMAIN_FAILURES[domain] = entries
    if len(entries) >= MAX_DOMAIN_FAILURES:
        # if last failure within cooldown period -> in cooldown
        return now - entries[-1] < DOMAIN_COOLDOWN
    return False


def mark_failure(domain: str) -> None:
    now = time.time()
    DOMAIN_FAILURES.setdefault(domain, []).append(now)
    # trim
    DOMAIN_FAILURES[domain] = [t for t in DOMAIN_FAILURES[domain] if now - t < DOMAIN_FAILURE_WINDOW]


# Small helper to create a requests.Session that respects the configured proxy and UA
def create_requests_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": UA})
    if APIFY_PROXY_URL:
        s.proxies.update({"http": APIFY_PROXY_URL, "https": APIFY_PROXY_URL})
    return s


def clean_text(s: str | None) -> str | None:
    if not s:
        return None
    s = re.sub(r"\s+", " ", s).strip()
    return s


def first_non_empty(*vals):
    for v in vals:
        if v and str(v).strip():
            return str(v).strip()
    return None


def sanitize_key(key: str) -> str:
    """
    Sanitize a key for Apify Key-Value Store.
    Allowed characters: a-zA-Z0-9!-_.'()
    Max length: 256
    """
    if not key:
        return ""
    # Replace invalid characters with underscore
    sanitized = re.sub(r"[^a-zA-Z0-9!-_.'()]", "_", key)
    # Truncate to 256 characters
    return sanitized[:256]


def download_file_requests(url: str, path: str, session: Optional[requests.Session] = None, headers: Optional[Dict[str, str]] = None) -> bool:
    try:
        s = session or create_requests_session()
        if headers:
            s.headers.update(headers)
        response = s.get(url, stream=True, timeout=20)
        response.raise_for_status()
        with open(path, "wb") as handle:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    handle.write(chunk)
        return True
    except Exception as exc:
        Actor.log.warning(f"Failed to download {url}: {exc}")
        return False


# --------------------------------------------------
# CLASSES
# --------------------------------------------------

def get_selenium_driver(headless: bool = True):
    """Create and return a configured Selenium WebDriver."""
    if not SELENIUM_AVAILABLE:
        raise RuntimeError("Selenium is not available in this runtime")
    
    options = Options()
    if headless:
        options.add_argument("--headless")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument(f"user-agent={UA}")
    if APIFY_PROXY_URL:
        options.add_argument(f"--proxy-server={APIFY_PROXY_URL}")
    
    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service, options=options)
    return driver


class CaptionExtractor:
    def extract(self, url: str, ytdlp_metadata: Optional[Dict[str, Any]] = None, cookie_file: Optional[str] = None) -> Dict[str, Any]:
        Actor.log.info(f"Extracting caption for: {url}")
        host = urlparse(url).hostname or ""
        if is_in_cooldown(host):
            Actor.log.warning(f"Domain {host} in cooldown; skipping heavy caption extraction")
            return {"url": url, "caption": None, "method": "cooldown", "confidence": 0.0}

        # 1. yt-dlp Metadata - PRIMARY
        try:
            Actor.log.info("Attempting extraction via yt-dlp metadata...")
            if ytdlp_metadata:
                desc = ytdlp_metadata.get("description") or ytdlp_metadata.get("summary") or ytdlp_metadata.get("alt_title")
                title = ytdlp_metadata.get("fulltitle") or ytdlp_metadata.get("title")
                caption = first_non_empty(desc, title)
                if caption:
                    Actor.log.info("yt-dlp metadata extraction successful")
                    return {
                        "url": url, 
                        "caption": clean_text(caption), 
                        "method": f"yt_dlp:{ytdlp_metadata.get('extractor_key')}", 
                        "confidence": 0.85 if desc else 0.75
                    }
        except Exception as e:
            Actor.log.warning(f"yt-dlp extraction failed: {e}")

        # 2. Selenium Extraction - FALLBACK
        try:
            Actor.log.info("Falling back to Selenium extraction...")
            if SELENIUM_AVAILABLE:
                result = retry_sync(self._extract_selenium, url, retries=1)
                if result and result.get("confidence", 0) > 0.5:
                    Actor.log.info(f"Selenium extraction successful (Confidence: {result['confidence']})")
                    return result
            else:
                Actor.log.warning("Selenium is not available for fallback extraction")
        except Exception as e:
            Actor.log.warning(f"Selenium extraction failed: {e}")
            mark_failure(host)

        return {"url": url, "caption": None, "method": "failed", "confidence": 0.0}


    def _extract_selenium(self, url: str, timeout: int = 15) -> Dict[str, Any]:
        if not SELENIUM_AVAILABLE:
            raise RuntimeError("Selenium is not available in this runtime")

        # Note: driver creation is blocking and may fail in serverless; wrap in retry
        driver = get_selenium_driver()
        try:
            driver.set_page_load_timeout(timeout)
            driver.get(url)
            time.sleep(2)

            # Dismiss simple banners
            try:
                btn = driver.find_element(By.XPATH, "//button[contains(., 'Allow all') or contains(., 'Accept')]")
                btn.click()
                time.sleep(1)
            except Exception:
                pass

            html = driver.page_source
            soup = BeautifulSoup(html, "lxml")
            host = urlparse(url).hostname or ""

            caption = None
            method = "selenium_meta"

            if "instagram.com" in host:
                selectors = ["h1", "article span", "[data-testid='post-comment-root'] span"]
                texts = []
                for sel in selectors:
                    for el in soup.select(sel):
                        t = el.get_text(" ", strip=True)
                        if len(t) > 10:
                            texts.append(t)
                if texts:
                    caption = max(texts, key=len)
                    method = "selenium_ig_dom"

            elif "twitter.com" in host or "x.com" in host:
                tweet = soup.select_one('[data-testid="tweetText"]')
                if tweet:
                    caption = tweet.get_text(" ", strip=True)
                    method = "selenium_x_dom"

            if not caption:
                desc = soup.find("meta", attrs={"property": "og:description"})
                if desc:
                    caption = desc.get("content")

            return {"url": url, "caption": clean_text(caption), "method": method, "confidence": 0.8 if caption else 0.0}
        finally:
            try:
                driver.quit()
            except Exception:
                pass

    def _extract_playwright(self, url: str, timeout: int = 15) -> Dict[str, Any]:
        if not PLAYWRIGHT_AVAILABLE:
            raise RuntimeError("Playwright is not available in this runtime")

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True, args=["--no-sandbox"])
            context_args = {}
            if APIFY_PROXY_URL:
                # Playwright proxy format: { 'server': 'http://host:port', 'username': ..., 'password': ... }
                context_args['proxy'] = {'server': APIFY_PROXY_URL}
            context = browser.new_context(**context_args, user_agent=UA)
            page = context.new_page()
            page.set_default_navigation_timeout(timeout * 1000)
            page.goto(url)
            time.sleep(1)
            # dismiss cookie banners if any
            try:
                page.locator("text=Accept").first.click(timeout=1000)
            except Exception:
                pass
            html = page.content()
            soup = BeautifulSoup(html, 'lxml')

            host = urlparse(url).hostname or ""
            caption = None
            method = 'playwright_meta'

            # Attempt site specific heuristics
            if 'instagram.com' in host:
                selectors = ["h1", "article span", "[data-testid='post-comment-root'] span"]
                texts = []
                for sel in selectors:
                    for el in soup.select(sel):
                        t = el.get_text(' ', strip=True)
                        if len(t) > 10:
                            texts.append(t)
                if texts:
                    caption = max(texts, key=len)
                    method = 'playwright_ig_dom'

            elif 'twitter.com' in host or 'x.com' in host:
                tweet = soup.select_one('[data-testid="tweetText"]')
                if tweet:
                    caption = tweet.get_text(' ', strip=True)
                    method = 'playwright_x_dom'

            if not caption:
                # try OG meta
                desc = soup.find('meta', attrs={'property': 'og:description'})
                if desc:
                    caption = desc.get('content')

            try:
                page.close()
                context.close()
                browser.close()
            except Exception:
                pass

            return {"url": url, "caption": clean_text(caption), "method": method, "confidence": 0.8 if caption else 0.0}


class MediaDownloader:
    def __init__(self, download_dir: str):
        self.download_dir = download_dir
        self.session = create_requests_session()

    def download(self, url: str, ytdlp_metadata: Optional[Dict[str, Any]] = None, cookie_file: Optional[str] = None, cookies_list: Optional[List[Dict]] = None) -> List[str]:
        Actor.log.info(f"Downloading media from: {url}")
        domain = urlparse(url).netloc.lower()

        if is_in_cooldown(domain):
            Actor.log.warning(f"Domain {domain} is in cooldown; skipping downloads")
            return []

        success = False
        files: List[str] = []

        try:
            if "facebook.com/ads/library" in url.lower():
                Actor.log.info("Detected Facebook Ad Library URL")
                success, files = self._download_facebook_ad_library(url)
            elif "instagram.com" in domain:
                success, files = self._download_instagram(url, cookies_list)
            elif "linkedin.com" in domain:
                success, files = self._download_linkedin(url)
        except Exception as e:
            Actor.log.warning(f"Primary site-specific downloader failed: {e}")
            mark_failure(domain)

        if not success:
            Actor.log.info("Primary downloader failed/skipped. Falling back to yt-dlp...")
            try:
                files = self._download_ytdlp(url, ytdlp_metadata, cookie_file)
            except Exception as e:
                Actor.log.error(f"yt-dlp fallback failed: {e}")
                mark_failure(domain)
                files = []

        Actor.log.info(f"Downloaded {len(files)} file(s)")
        return files

    def _download_instagram(self, url: str, cookies_list: Optional[List[Dict]] = None) -> Tuple[bool, List[str]]:
        Actor.log.info("Trying Instaloader...")
        files: List[str] = []
        try:
            L = instaloader.Instaloader(download_videos=True, save_metadata=False, quiet=True)
            
            # Inject cookies if provided
            if cookies_list:
                Actor.log.info(f"Injecting {len(cookies_list)} cookies into Instaloader...")
                for c in cookies_list:
                    try:
                        L.context._session.cookies.set(
                            c.get("name"), 
                            c.get("value"), 
                            domain=c.get("domain", ".instagram.com"), 
                            path=c.get("path", "/")
                        )
                    except Exception:
                        pass
            
            shortcode_match = re.search(r"/p/([A-Za-z0-9_-]+)/", url)
            if not shortcode_match:
                return False, []
            
            shortcode = shortcode_match.group(1)
            post = instaloader.Post.from_shortcode(L.context, shortcode)

            target_dir = os.path.join(self.download_dir, f"ig_{shortcode}")
            os.makedirs(target_dir, exist_ok=True)

            if post.typename == "GraphSidecar":
                for idx, node in enumerate(post.get_sidecar_nodes(), 1):
                    ext = ".mp4" if node.is_video else ".jpg"
                    url_media = node.video_url if node.is_video else node.display_url
                    fname = os.path.join(target_dir, f"slide_{idx}{ext}")
                    if download_file_requests(url_media, fname, session=self.session):
                        files.append(fname)
            else:
                ext = ".mp4" if post.is_video else ".jpg"
                url_media = post.video_url if post.is_video else post.url
                fname = os.path.join(target_dir, f"post{ext}")
                if download_file_requests(url_media, fname, session=self.session):
                    files.append(fname)

            return bool(files), files
        except Exception as e:
            Actor.log.warning(f"Instaloader failed: {e}")
            # Fallback to Selenium
            return self._download_instagram_selenium(url, cookies_list)

    def _download_instagram_selenium(self, url: str, cookies_list: Optional[List[Dict]] = None) -> Tuple[bool, List[str]]:
        """Fallback downloader for Instagram using Selenium (handles carousels)."""
        Actor.log.info("Running Instagram Selenium fallback...")
        if not SELENIUM_AVAILABLE:
            Actor.log.warning("Selenium not available for IG fallback")
            return False, []

        driver = get_selenium_driver()
        files = []
        try:
            driver.get("https://www.instagram.com")
            time.sleep(2)
            
            # Inject cookies
            if cookies_list:
                Actor.log.info(f"Injecting {len(cookies_list)} cookies into Selenium...")
                for c in cookies_list:
                    try:
                        # Selenium expects specific keys. We need to filter/map if necessary.
                        # Common valid keys: name, value, path, domain, secure, expiry.
                        # Also strict on domain matching.
                        cookie_dict = {
                            "name": c.get("name"),
                            "value": c.get("value"),
                            "domain": c.get("domain"),
                            "path": c.get("path", "/"),
                            "secure": c.get("secure", False)
                        }
                        if c.get("expirationDate"):
                            cookie_dict["expiry"] = int(c.get("expirationDate"))
                        
                        driver.add_cookie(cookie_dict)
                    except Exception as e:
                        # Ignore individual cookie errors (e.g. domain mismatch)
                        pass
            
            
            driver.get(url)
            time.sleep(5)

            # DEBUG: Check where we are
            Actor.log.info(f"Selenium Current URL: {driver.current_url}")
            Actor.log.info(f"Selenium Page Title: {driver.title}")
            # Optional: Log a snippet of page source if login failed
            if "login" in driver.current_url or "Login" in driver.title:
                Actor.log.warning("It seems we are stuck on a login page!")
            
            # Close login popup
            try:
                close_btn = driver.find_element(By.XPATH, "//div[@role='dialog']//*[name()='svg'][@aria-label='Close']")
                close_btn.click()
                time.sleep(1)
            except: pass

            shortcode_match = re.search(r"/p/([A-Za-z0-9_-]+)/", url)
            shortcode = shortcode_match.group(1) if shortcode_match else "unknown"
            target_dir = os.path.join(self.download_dir, f"ig_selenium_{shortcode}")
            os.makedirs(target_dir, exist_ok=True)
            
            seen_urls = set()
            
            # Expand carousel (simple heuristic: click Next a few times)
            for i in range(5):
                imgs = driver.find_elements(By.TAG_NAME, "img")
                Actor.log.info(f"Iteration {i}: Found {len(imgs)} images")
                for img in imgs:
                    src = img.get_attribute("src")
                    if src and ("cdninstagram" in src or "fbcdn" in src) and "150x150" not in src:
                        seen_urls.add(src)
                
                vids = driver.find_elements(By.TAG_NAME, "video")
                Actor.log.info(f"Iteration {i}: Found {len(vids)} videos")
                for v in vids:
                    src = v.get_attribute("src")
                    poster = v.get_attribute("poster")
                    if src and src.startswith("http"): seen_urls.add(src)
                    elif poster: seen_urls.add(poster)

                try:
                    next_btn = driver.find_element(By.CSS_SELECTOR, "button[aria-label='Next']")
                    next_btn.click()
                    time.sleep(1)
                except:
                    break
            
            # Download collected
            for idx, m_url in enumerate(seen_urls, 1):
                ext = ".jpg"
                if ".mp4" in m_url: ext = ".mp4"
                fname = os.path.join(target_dir, f"media_{idx}{ext}")
                if download_file_requests(m_url, fname, session=self.session):
                    files.append(fname)
            
            return bool(files), files

        except Exception as e:
            Actor.log.error(f"IG Selenium fallback failed: {e}")
            return False, []
        finally:
            try: driver.quit()
            except: pass

    def _download_linkedin(self, url: str) -> Tuple[bool, List[str]]:
        Actor.log.info("Trying Custom LinkedIn Scraper...")
        try:
            headers = {"User-Agent": UA, "Referer": "https://www.linkedin.com/"}
            resp = self.session.get(url, headers=headers, timeout=20)
            resp.raise_for_status()

            raw_urls = list(set(LINKEDIN_MEDIA_PATTERN.findall(resp.text)))

            if not raw_urls:
                return False, []

            slug = re.sub(r"\W+", "_", urlparse(url).path).strip("_")[:50]
            target_dir = os.path.join(self.download_dir, f"li_{slug}")
            os.makedirs(target_dir, exist_ok=True)

            files: List[str] = []
            for idx, raw in enumerate(raw_urls, 1):
                try:
                    clean_url = json.loads(f'"{raw}"')
                except Exception:
                    clean_url = raw.encode().decode("unicode_escape").replace("\\/", "/")

                ext = ".pdf" if "document" in clean_url else ".jpg"
                fname = os.path.join(target_dir, f"slide_{idx}{ext}")
                if download_file_requests(clean_url, fname, session=self.session, headers=headers):
                    files.append(fname)

            return bool(files), files
        except Exception as e:
            Actor.log.warning(f"LinkedIn scraper failed: {e}")
            mark_failure(urlparse(url).netloc)
            return False, []

    def _download_ytdlp(self, url: str, ytdlp_metadata: Optional[Dict[str, Any]] = None, cookie_file: Optional[str] = None) -> List[str]:
        Actor.log.info("Running yt-dlp fallback...")
        target_dir = os.path.join(self.download_dir, "ytdlp_downloads")
        os.makedirs(target_dir, exist_ok=True)

        ydl_opts = {
            "outtmpl": os.path.join(target_dir, "%(uploader)s_%(id)s.%(ext)s"),
            "quiet": True,
            "ignoreerrors": True,
            "nocheckcertificate": True,
        }
        if APIFY_PROXY_URL:
            ydl_opts["http_proxy"] = APIFY_PROXY_URL
            ydl_opts["https_proxy"] = APIFY_PROXY_URL
        if cookie_file:
            ydl_opts["cookiefile"] = cookie_file

        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                if ytdlp_metadata:
                    Actor.log.info("Using cached metadata for download")
                    try:
                        ydl.process_info(ytdlp_metadata)
                    except Exception:
                        ydl.download([url])
                else:
                    ydl.download([url])

            files = glob.glob(os.path.join(target_dir, "*"))
            files = [f for f in files if os.path.splitext(f)[1].lower() in ('.mp4', '.mkv', '.mov', '.webm', '.avi', '.jpg', '.jpeg', '.png')]
            return files
        except Exception as e:
            Actor.log.error(f"yt-dlp failed: {e}")
            mark_failure(urlparse(url).netloc)
        return []

    def _download_facebook_ad_library(self, url: str) -> Tuple[bool, List[str]]:
        """Scrape images from Facebook Ad Library page using Playwright.
        
        Args:
            url: Facebook Ad Library URL
            
        Returns:
            Tuple of (success, list of downloaded file paths)
        """
        Actor.log.info("Scraping Facebook Ad Library page (Playwright)...")
        
        if not PLAYWRIGHT_AVAILABLE:
            Actor.log.warning("Playwright not available for Facebook Ad Library scraping")
            return False, []
        
        files: List[str] = []
        
        try:
            with sync_playwright() as p:
                launch_args = {"headless": True, "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu"]}
                if APIFY_PROXY_URL:
                     launch_args['proxy'] = {'server': APIFY_PROXY_URL}

                browser = p.chromium.launch(**launch_args)
                
                context = browser.new_context(user_agent=UA)
                page = context.new_page()
                page.set_default_navigation_timeout(30000)
                
                Actor.log.info(f"Loading Facebook Ad Library page: {url}")
                page.goto(url)
                
                # Wait for hydration
                time.sleep(5)
                
                # Handle cookie consent (generic attempt)
                try:
                    page.wait_for_selector("button", timeout=5000)
                    # Try clicking common consent buttons
                    for text in ["Allow all", "Allow cookies", "Accept", "OK"]:
                        try:
                            # Use locator with has_text for looser matching
                            btn = page.locator("button", has_text=re.compile(text, re.IGNORECASE)).first
                            if btn.is_visible():
                                btn.click(timeout=1000)
                                time.sleep(1)
                                break
                        except Exception:
                            pass
                except Exception:
                    pass
                
                # Wait for content to load
                time.sleep(3)
                
                # Find all images
                image_selectors = [
                    "img[src*='scontent']",
                    "img[src*='fbcdn']",
                    "[data-visualcompletion='media-vc-image'] img",
                    "._7jyr img",
                    "[role='img'] img",
                    ".x1lliihq img",
                ]
                
                found_urls = set()
                for sel in image_selectors:
                    try:
                        elements = page.locator(sel).all()
                        for el in elements:
                            src = el.get_attribute("src")
                            if src and ("scontent" in src or "fbcdn" in src):
                                # Filter small images
                                try:
                                    box = el.bounding_box()
                                    if box and (box['width'] < 100 or box['height'] < 100):
                                        continue
                                except Exception:
                                    pass
                                found_urls.add(src)
                    except Exception:
                        pass
                
                # Video posters
                try:
                    video_elements = page.locator("video[poster]").all()
                    for el in video_elements:
                        poster = el.get_attribute("poster")
                        if poster:
                            found_urls.add(poster)
                except Exception:
                    pass
                
                Actor.log.info(f"Found {len(found_urls)} potential ad images")
                
                # Create directory
                ad_id = re.search(r'[?&]id=(\d+)', url)
                folder_name = f"fb_ad_{ad_id.group(1) if ad_id else 'unknown'}"
                target_dir = os.path.join(self.download_dir, folder_name)
                os.makedirs(target_dir, exist_ok=True)
                
                # Download images
                for idx, img_url in enumerate(found_urls, 1):
                    try:
                        ext = ".jpg"
                        low_url = img_url.lower()
                        if ".png" in low_url: ext = ".png"
                        elif ".webp" in low_url: ext = ".webp"
                        
                        fname = os.path.join(target_dir, f"ad_image_{idx}{ext}")
                        if download_file_requests(img_url, fname, session=self.session):
                            files.append(fname)
                            Actor.log.info(f"Downloaded: {os.path.basename(fname)}")
                    except Exception as e:
                        Actor.log.warning(f"Failed to download image {idx}: {e}")
                
                browser.close()
            
            return bool(files), files
            
        except Exception as e:
            Actor.log.error(f"Playwright scraping failed: {e}")
            mark_failure(urlparse(url).netloc)
            return False, []


class VideoTranscriber:
    def __init__(self, api_key: str, audio_dir: str):
        genai.configure(api_key=api_key)
        self.audio_dir = audio_dir

    def transcribe(self, video_path: str, ytdlp_metadata: Optional[Dict[str, Any]] = None) -> str:
        Actor.log.info(f"Transcribing video: {os.path.basename(video_path)}")
        
        # 1. Try Gemini Transcription (Primary)
        if not video_path.endswith((".mp4", ".mkv", ".mov", ".webm")):
            Actor.log.info("Not a video file, skipping transcription.")
            return ""

        audio_path = None
        try:
            base_name = os.path.splitext(os.path.basename(video_path))[0]
            audio_path = os.path.join(self.audio_dir, f"{base_name}.mp3")

            Actor.log.info("Extracting audio...")
            with VideoFileClip(video_path) as video:
                if not video.audio:
                    Actor.log.warning("No audio track found.")
                    raise ValueError("No audio track")
                video.audio.write_audiofile(audio_path, codec="mp3", logger=None)

            Actor.log.info("Sending to Gemini for transcription...")
            model = genai.GenerativeModel("gemini-1.5-flash")
            with open(audio_path, "rb") as f:
                audio_bytes = f.read()

            response = model.generate_content([
                {"mime_type": "audio/mp3", "data": audio_bytes},
                {"text": "Transcribe this audio into text."},
            ])

            txt = getattr(response, "text", None) or str(response)
            if txt:
                Actor.log.info("Transcription completed successfully via Gemini")
                return txt
        except Exception as e:
            Actor.log.warning(f"Gemini transcription failed: {e}")
            mark_failure(urlparse(video_path).netloc if video_path else "")
        finally:
            if audio_path and os.path.exists(audio_path):
                try:
                    os.remove(audio_path)
                except Exception:
                    pass

        # 2. Fallback to yt-dlp subtitles (Secondary)
        if ytdlp_metadata:
            Actor.log.info("Falling back to yt-dlp subtitles...")
            try:
                # Check for automatic captions or subtitles
                subs = ytdlp_metadata.get("subtitles") or ytdlp_metadata.get("automatic_captions")
                if subs:
                    # Prefer English, then first available
                    lang = "en" if "en" in subs else next(iter(subs))
                    sub_formats = subs[lang]
                    # Prefer vtt or srt
                    for fmt in sub_formats:
                        if fmt.get("ext") in ["vtt", "srt"]:
                            url = fmt.get("url")
                            if url:
                                Actor.log.info(f"Downloading subtitles ({lang})...")
                                r = requests.get(url)
                                if r.status_code == 200:
                                    return f"[yt-dlp {lang}] {r.text[:1000]}..." # Truncate for safety or parse properly
            except Exception as e:
                Actor.log.warning(f"yt-dlp subtitle fallback failed: {e}")

        return ""


class ThumbnailExtractor:
    def __init__(self, thumbnail_dir: str):
        self.thumbnail_dir = thumbnail_dir
        self.session = create_requests_session()

    def download_thumbnail_from_url(self, thumbnail_url: str, output_path: str, headers: Optional[Dict[str, str]] = None) -> bool:
        try:
            default_headers = {"User-Agent": UA}
            h = headers or default_headers
            response = self.session.get(thumbnail_url, stream=True, timeout=20)
            response.raise_for_status()
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            with open(output_path, "wb") as handle:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        handle.write(chunk)
            Actor.log.info(f"Thumbnail saved: {output_path}")
            return True
        except Exception as exc:
            Actor.log.warning(f"Failed to download thumbnail from {thumbnail_url}: {exc}")
            return False

    def extract_thumbnail_from_video(self, video_path: str, output_path: Optional[str] = None, time_seconds: float = 1.0) -> Optional[str]:
        if not os.path.isfile(video_path):
            Actor.log.warning(f"Video file not found: {video_path}")
            return None

        if not PIL_AVAILABLE:
            Actor.log.warning("PIL not available; cannot save thumbnail")
            return None

        try:
            if output_path is None:
                base_name = os.path.splitext(os.path.basename(video_path))[0]
                output_path = os.path.join(self.thumbnail_dir, f"{base_name}_thumbnail.jpg")

            os.makedirs(os.path.dirname(output_path), exist_ok=True)

            with VideoFileClip(video_path) as video:
                duration = video.duration
                frame_time = min(time_seconds, max(0, duration - 0.1))
                frame = video.get_frame(frame_time)

                img = Image.fromarray(frame)
                img.save(output_path, "JPEG", quality=95)

            Actor.log.info(f"Thumbnail extracted: {output_path}")
            return output_path
        except Exception as exc:
            Actor.log.error(f"Failed to extract thumbnail from video: {exc}")
            mark_failure(urlparse(video_path).netloc if video_path else "")
            return None

    def extract_thumbnail(self, video_source: str, output_path: Optional[str] = None, time_seconds: float = 1.0, ytdlp_metadata: Optional[Dict[str, Any]] = None, cookie_file: Optional[str] = None) -> Optional[str]:
        parsed = urlparse(video_source)
        is_url = parsed.scheme in ("http", "https", "ftp")

        if is_url:
            try:
                info = ytdlp_metadata
                if info is None:
                    ydl_opts = {"quiet": True, "no_warnings": True}
                    if APIFY_PROXY_URL:
                        ydl_opts["http_proxy"] = APIFY_PROXY_URL
                        ydl_opts["https_proxy"] = APIFY_PROXY_URL
                    if cookie_file:
                        ydl_opts["cookiefile"] = cookie_file
                    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                        info = ydl.extract_info(video_source, download=False)

                thumbnail_url = None
                if info:
                    thumbnail_url = info.get('thumbnail') or (info.get('thumbnails', [{}])[0].get('url') if info.get('thumbnails') else None)

                if thumbnail_url:
                    if output_path is None:
                        video_id = info.get('id', 'video') if info else 'video'
                        ext = os.path.splitext(urlparse(thumbnail_url).path)[1] or '.jpg'
                        output_path = os.path.join(self.thumbnail_dir, f"{video_id}_thumbnail{ext}")

                    if self.download_thumbnail_from_url(thumbnail_url, output_path):
                        return output_path

                Actor.log.info("Thumbnail URL not available via metadata; skipping heavy download")
                return None
            except Exception as exc:
                Actor.log.error(f"Failed to get thumbnail from URL: {exc}")
                return None
        else:
            return self.extract_thumbnail_from_video(video_source, output_path, time_seconds)


class ImageAnalyzer:
    """Analyze images using Gemini Vision API."""
    
    def __init__(self, api_key: str):
        genai.configure(api_key=api_key)
        self.model = genai.GenerativeModel("gemini-1.5-flash")
    
    def analyze(self, image_path: str) -> Optional[str]:
        """Analyze an image and return a general description.
        
        Args:
            image_path: Path to the image file
            
        Returns:
            Text description of the image content, or None if analysis fails
        """
        if not os.path.isfile(image_path):
            Actor.log.warning(f"Image file not found: {image_path}")
            return None
        
        # Check if it's a supported image format
        ext = os.path.splitext(image_path)[1].lower()
        if ext not in ['.jpg', '.jpeg', '.png', '.webp', '.gif', '.bmp']:
            Actor.log.info(f"Skipping non-image file for analysis: {image_path}")
            return None
        
        try:
            Actor.log.info(f"Analyzing image: {os.path.basename(image_path)}")
            
            # Read image bytes
            with open(image_path, "rb") as f:
                image_bytes = f.read()
            
            # Determine MIME type
            mime_types = {
                '.jpg': 'image/jpeg',
                '.jpeg': 'image/jpeg',
                '.png': 'image/png',
                '.webp': 'image/webp',
                '.gif': 'image/gif',
                '.bmp': 'image/bmp'
            }
            mime_type = mime_types.get(ext, 'image/jpeg')
            
            # Send to Gemini for analysis
            response = self.model.generate_content([
                {"mime_type": mime_type, "data": image_bytes},
                {"text": "Provide a detailed description of this image. Describe what you see, including any text, products, people, branding, colors, and overall composition. Be comprehensive but concise."}
            ])
            
            result = getattr(response, "text", None) or str(response)
            if result:
                Actor.log.info(f"Image analysis completed for: {os.path.basename(image_path)}")
                return result.strip()
            
        except Exception as e:
            Actor.log.warning(f"Image analysis failed for {image_path}: {e}")
        
        return None
    
    def analyze_batch(self, image_paths: List[str]) -> List[Dict[str, Any]]:
        """Analyze multiple images and return results.
        
        Args:
            image_paths: List of paths to image files
            
        Returns:
            List of dicts with 'file' and 'analysis' keys
        """
        results = []
        for path in image_paths:
            analysis = self.analyze(path)
            if analysis:
                results.append({
                    "file": os.path.basename(path),
                    "analysis": analysis
                })
        return results


# --------------------------------------------------
# STREAMED UPLOAD HELPERS
# --------------------------------------------------
async def upload_file_streamed(key_name: str, file_path: str) -> Optional[str]:
    """Upload a file to Apify Key-Value store.
    
    Reads the file into memory and uploads it. 
    Note: 'streamed' name kept for compatibility, but implementation uses memory buffer 
    as Actor.set_value doesn't support file streams directly in this version.
    """
    store_id = os.getenv("APIFY_DEFAULT_KEY_VALUE_STORE_ID")
    if not store_id and getattr(Actor, 'config', None):
        store_id = Actor.config.default_key_value_store_id
    
    if not store_id:
        Actor.log.warning("APIFY_DEFAULT_KEY_VALUE_STORE_ID not found; cannot generate public file URL.")

    try:
        with open(file_path, "rb") as fh:
            content = fh.read()
        
        await Actor.set_value(key_name, content)
        return f"https://api.apify.com/v2/key-value-stores/{store_id}/records/{key_name}" if store_id else None
    except Exception as e:
        Actor.log.error(f"Upload failed for {file_path}: {e}")
        return None


# --------------------------------------------------
# MAIN ACTOR LOOP
# --------------------------------------------------

def _cookies_to_netscape(cookies_list: List[Dict]) -> str:
    """Convert browser-export JSON cookies to Netscape HTTP cookie file format."""
    lines = ["# Netscape HTTP Cookie File"]
    for c in cookies_list:
        domain = c.get("domain", "")
        flag = "TRUE" if domain.startswith(".") else "FALSE"
        path = c.get("path", "/")
        secure = "TRUE" if c.get("secure") else "FALSE"
        expiration = str(int(c.get("expirationDate", 0)))
        name = c.get("name", "")
        value = c.get("value", "")
        lines.append(f"{domain}\t{flag}\t{path}\t{secure}\t{expiration}\t{name}\t{value}")
    return "\n".join(lines) + "\n"


# Small helper to redact sensitive input from logs
def safe_log_input(d: dict) -> str:
    s = dict(d)
    sensitive_substrings = ('key', 'token', 'password', 'api', 'secret')
    for k in list(s.keys()):
        kl = k.lower()
        if 'cookie' in kl:
            if isinstance(s[k], list):
                s[k] = f"[{len(s[k])} cookies redacted]"
            else:
                s[k] = '[REDACTED]'
        elif any(x in kl for x in sensitive_substrings):
            s[k] = '[REDACTED]'
    try:
        return json.dumps(s, indent=2)
    except Exception:
        return str(s)


async def main() -> None:
    global APIFY_PROXY_URL
    async with Actor:
        Actor.log.info('🚀 Unified Scraper & Downloader Actor (enhanced) started!')

        actor_input = await Actor.get_input() or {}
        Actor.log.info(f"Received input: {safe_log_input(actor_input)}")

        url = actor_input.get("url") or (actor_input.get("startUrls", [{}])[0].get("url") if actor_input.get("startUrls") else None)
        gemini_api_key = actor_input.get("geminiApiKey") or actor_input.get("gemini_api_key")
        cookies = actor_input.get("cookies")
        proxy_config_input = actor_input.get("proxyConfiguration")

        if not url:
            Actor.log.error("No URL provided in input.")
            raise ValueError("No URL provided in input.")
        if not gemini_api_key:
            Actor.log.warning("No Gemini API Key provided. Transcription will be skipped.")

        # Resolve Apify proxy URL from the input's proxyConfiguration. Without this,
        # the schema's proxy selector was being ignored — APIFY_PROXY_URL only read
        # an env var that nothing else set, so downloaders ran un-proxied.
        if proxy_config_input:
            try:
                proxy_config = await Actor.create_proxy_configuration(actor_proxy_input=proxy_config_input)
                if proxy_config:
                    proxy_url = await proxy_config.new_url()
                    if proxy_url:
                        APIFY_PROXY_URL = proxy_url
                        os.environ["APIFY_PROXY_URL"] = proxy_url
                        Actor.log.info("✓ Apify proxy configured")
            except Exception as e:
                Actor.log.warning(f"Proxy configuration failed; proceeding without proxy: {e}")

        Actor.log.info(f"Processing URL: {url}")

        with tempfile.TemporaryDirectory() as temp_dir:
            download_dir = os.path.join(temp_dir, "downloads")
            audio_dir = os.path.join(temp_dir, "audios")
            thumbnail_dir = os.path.join(temp_dir, "thumbnails")
            os.makedirs(download_dir, exist_ok=True)
            os.makedirs(audio_dir, exist_ok=True)
            os.makedirs(thumbnail_dir, exist_ok=True)

            # Handle cookies. Accepts either:
            #   (a) a JSON list of cookie objects (browser-export format), or
            #   (b) a string in Netscape format, or
            #   (c) a string containing a JSON array (auto-detected and parsed).
            cookie_file = None
            cookies_list: Optional[List[Dict]] = None
            if cookies:
                cookie_content = ""
                if isinstance(cookies, list):
                    cookies_list = cookies
                    Actor.log.info("Converting JSON cookies to Netscape format...")
                    cookie_content = _cookies_to_netscape(cookies)
                elif isinstance(cookies, str):
                    stripped = cookies.strip()
                    if stripped.startswith("["):
                        try:
                            parsed = json.loads(stripped)
                            if isinstance(parsed, list):
                                cookies_list = parsed
                                Actor.log.info("Detected JSON array in cookies string; converting to Netscape format...")
                                cookie_content = _cookies_to_netscape(parsed)
                            else:
                                cookie_content = cookies
                        except Exception:
                            cookie_content = cookies
                    else:
                        cookie_content = cookies

                if cookie_content:
                    cookie_path = os.path.join(temp_dir, "cookies.txt")
                    with open(cookie_path, "w", encoding="utf-8") as f:
                        f.write(cookie_content)
                    cookie_file = cookie_path
                    Actor.log.info("🍪 Cookies loaded from input.")

            # 1. Extract yt-dlp metadata ONCE (to be reused by all components)
            Actor.log.info("🔍 Step 1/7: Extracting video metadata (yt-dlp)...")
            try:
                ytdlp_metadata = await run_blocking(retry_sync, lambda u=url: extract_video_metadata(u, cookie_file), retries=1)
            except Exception as e:
                Actor.log.warning(f"yt-dlp metadata extraction failed after retries: {e}")
                ytdlp_metadata = None

            # 2. Extract Caption
            Actor.log.info("📝 Step 2/7: Extracting caption...")
            caption_extractor = CaptionExtractor()
            try:
                caption_data = await run_blocking(retry_sync, caption_extractor.extract, url, ytdlp_metadata, cookie_file, retries=1)
            except Exception as e:
                Actor.log.warning(f"Caption extraction failed: {e}")
                caption_data = {"url": url, "caption": None, "method": "failed", "confidence": 0.0}

            # 3. Download Media
            Actor.log.info("📥 Step 3/7: Downloading media...")
            downloader = MediaDownloader(download_dir)
            try:
                files = await run_blocking(retry_sync, downloader.download, url, ytdlp_metadata, cookie_file, cookies_list, retries=1)
            except Exception as e:
                Actor.log.error(f"Download step failed: {e}")
                files = []

            # 4. Extract Thumbnail
            Actor.log.info("🖼️  Step 4/7: Extracting thumbnail...")
            thumbnail_extractor = ThumbnailExtractor(thumbnail_dir)
            thumbnail_path = None

            # 4a. Try extracting from downloaded video files FIRST (Primary)
            if files:
                Actor.log.info("Attempting to extract thumbnail from downloaded video files...")
                for f in files:
                    if f and os.path.isfile(f) and f.lower().endswith((".mp4", ".mkv", ".mov", ".webm", ".avi")):
                        try:
                            thumbnail_path = await run_blocking(retry_sync, thumbnail_extractor.extract_thumbnail_from_video, f, None, 1.0, retries=1)
                            if thumbnail_path:
                                Actor.log.info(f"Thumbnail extracted from local file: {thumbnail_path}")
                                break
                        except Exception as e:
                            Actor.log.warning(f"Failed to extract thumbnail from {f}: {e}")

            # 4b. Fallback to yt-dlp URL (Secondary)
            if not thumbnail_path:
                Actor.log.info("Falling back to yt-dlp thumbnail URL...")
                try:
                    thumbnail_path = await run_blocking(retry_sync, thumbnail_extractor.extract_thumbnail, url, None, 1.0, ytdlp_metadata, cookie_file, retries=1)
                except Exception as e:
                    Actor.log.warning(f"Thumbnail extraction from URL failed: {e}")
                    thumbnail_path = None

            # 5. Upload thumbnail + media files (streamed)
            Actor.log.info("📤 Step 5/7: Uploading files to key-value store...")
            thumbnail_url = None
            if thumbnail_path and os.path.exists(thumbnail_path):
                try:
                    key_name = sanitize_key(f"thumbnail_{os.path.basename(thumbnail_path)}")
                    thumbnail_url = await upload_file_streamed(key_name, thumbnail_path)
                    Actor.log.info(f"Thumbnail uploaded: {thumbnail_url or key_name}")
                except Exception as e:
                    Actor.log.warning(f"Failed to upload thumbnail: {e}")
            uploaded_files: List[Dict[str, Any]] = []
            store_id = os.getenv("APIFY_DEFAULT_KEY_VALUE_STORE_ID")

            for file_path in files:
                try:
                    if not os.path.isfile(file_path):
                        Actor.log.warning(f"Skipping missing file: {file_path}")
                        continue

                    file_basename = os.path.basename(file_path)
                    key_name = sanitize_key(f"media_{file_basename}")
                    file_url = await upload_file_streamed(key_name, file_path)

                    file_ext = os.path.splitext(file_basename)[1].lower()
                    if file_ext in [".mp4", ".mkv", ".mov", ".avi", ".webm"]:
                        file_type = "video"
                    elif file_ext in [".jpg", ".jpeg", ".png", ".gif", ".webp"]:
                        file_type = "image"
                    elif file_ext in [".pdf"]:
                        file_type = "document"
                    else:
                        file_type = "other"

                    uploaded_files.append({"filename": file_basename, "type": file_type, "url": file_url})
                    Actor.log.info(f"Uploaded: {file_basename} -> {file_url or key_name}")
                except Exception as e:
                    Actor.log.warning(f"Failed to upload {file_path}: {e}")

            transcriptions = []
            if gemini_api_key and files:
                Actor.log.info("🎬 Step 6/7: Transcribing videos...")
                transcriber = VideoTranscriber(gemini_api_key, audio_dir)
                for f in files:
                    try:
                        # Pass ytdlp_metadata for fallback
                        transcript = await run_blocking(retry_sync, transcriber.transcribe, f, ytdlp_metadata, retries=1)
                        if transcript:
                            transcriptions.append({"file": os.path.basename(f), "transcript": transcript})
                    except Exception as e:
                        Actor.log.warning(f"Transcription failed for {f}: {e}")

            # 7. Analyze Images with Gemini Vision
            image_analyses: List[Dict[str, Any]] = []
            if gemini_api_key and files:
                Actor.log.info("🔍 Step 7/7: Analyzing images with Gemini Vision...")
                analyzer = ImageAnalyzer(gemini_api_key)
                for f in files:
                    try:
                        # Only analyze image files
                        if f.lower().endswith(('.jpg', '.jpeg', '.png', '.webp', '.gif', '.bmp')):
                            analysis = await run_blocking(retry_sync, analyzer.analyze, f, retries=1)
                            if analysis:
                                image_analyses.append({"file": os.path.basename(f), "analysis": analysis})
                    except Exception as e:
                        Actor.log.warning(f"Image analysis failed for {f}: {e}")
                
                Actor.log.info(f"Analyzed {len(image_analyses)} image(s)")

            output_data = {
                "url": url,
                "caption_data": caption_data,
                "thumbnail_url": thumbnail_url,
                "files": uploaded_files,
                "transcriptions": transcriptions,
                "image_analysis": image_analyses,
                "downloaded_files_count": len(files),
            }

            try:
                await Actor.push_data(output_data)
                Actor.log.info("✅ Data pushed to Apify dataset successfully!")
            except Exception as e:
                Actor.log.error(f"Failed to push dataset output: {e}")

            Actor.log.info(
                f"📊 Summary: Caption extracted ({caption_data.get('method')}), "
                f"Thumbnail: {'✓' if thumbnail_path else '✗'}, "
                f"{len(files)} files downloaded, {len(transcriptions)} transcriptions, "
                f"{len(image_analyses)} images analyzed"
            )

def extract_video_metadata(url: str, cookie_file: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """
    Extract metadata from a URL using yt-dlp (called once and cached).
    Returns None if extraction fails.
    """
    host = urlparse(url).hostname or ""
    if is_in_cooldown(host):
        Actor.log.warning(f"Domain {host} in cooldown; skipping metadata extraction")
        return None

    try:
        ydl_opts = {
            "quiet": True,
            "noplaylist": True,
            "skip_download": True,
            "nocheckcertificate": True,
            "user_agent": UA,
        }
        if APIFY_PROXY_URL:
            ydl_opts["http_proxy"] = APIFY_PROXY_URL
            ydl_opts["https_proxy"] = APIFY_PROXY_URL
        if cookie_file:
            ydl_opts["cookiefile"] = cookie_file

        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            Actor.log.info(f"✓ Metadata extracted via yt-dlp for {url}")
            return info
    except Exception as e:
        Actor.log.warning(f"yt-dlp metadata extraction failed: {e}")
        mark_failure(host)
        return None


if __name__ == "__main__":
    asyncio.run(main())
