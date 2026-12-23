#!/usr/bin/env python3
"""
tiktok_boost_bot.py — v3.4 (memory-optimized + network dump)
- Lazy Chrome: chỉ tạo driver khi có account due
- Kill Chrome + dọn process mồ côi sau mỗi account
- Giám sát RAM /proc/meminfo, tự pause khi RAM thấp
- Inject JS hook fetch/XHR → dump network log về Telegram sau mỗi account
- Telegram layer độc lập, không block event loop
"""

import asyncio
import functools
import io
import json
import logging
import os
import shutil
import signal
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import List, Optional, Tuple

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, ContextTypes,
    CallbackQueryHandler, MessageHandler, filters,
)

import undetected_chromedriver as uc
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import (
    TimeoutException, WebDriverException,
    InvalidSessionIdException, NoSuchWindowException,
)

# ─── CONFIG ────────────────────────────────────────────────────────────────

COOLDOWN_MIN = 15
STATE_FILE = os.environ.get("STATE_FILE", "/tmp/state.json")
MIN_FREE_RAM_MB = int(os.environ.get("MIN_FREE_RAM_MB", "120"))


class Mode(str, Enum):
    AUTO = "auto"
    ONESHOT = "oneshot"


@dataclass
class Config:
    bot_token: str
    allowed_chat_id: int
    allowed_user_id: int = 0
    mode: Mode = Mode.AUTO
    headless: bool = True
    interval_minutes: int = 15
    page_load_timeout: int = 60
    script_timeout: int = 30
    implicit_wait: int = 3
    recreate_after_failures: int = 2
    max_failures: int = 10
    sites: List[dict] = field(default_factory=lambda: [
        {"name": "tikfames.com", "url": "https://tikfames.com/free-tiktok-fans"},
        {"name": "tikfollowers.com", "url": "https://tikfollowers.com/free-tiktok-followers"},
    ])


CONFIG = Config(
    bot_token=os.environ["TELEGRAM_BOT_TOKEN"],
    allowed_chat_id=int(os.environ["TELEGRAM_CHAT_ID"]),
    allowed_user_id=(
        int(os.environ.get("TELEGRAM_ALLOWED_USER_ID", "0"))
        or int(os.environ["TELEGRAM_CHAT_ID"])
    ),
    headless=os.environ.get("HEADLESS", "true").lower() == "true",
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("main")


# ─── HELPERS ───────────────────────────────────────────────────────────────

def fmt_td(td: timedelta) -> str:
    total = int(td.total_seconds())
    if total <= 0:
        return "00:00"
    m, s = divmod(total, 60)
    return f"{m:02d}:{s:02d}"


def normalize_username(raw: str) -> str:
    s = raw.strip()
    if "tiktok.com/@" in s:
        s = s.split("tiktok.com/@", 1)[1]
    s = s.split("?")[0].split("/")[0].strip()
    if not s.startswith("@"):
        s = "@" + s
    return s


def get_available_ram_mb() -> Optional[int]:
    try:
        with open("/proc/meminfo", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
    except Exception:
        return None
    return None


def cleanup_stuck_chrome() -> None:
    try:
        uid = str(os.getuid())
    except Exception:
        uid = None
    for pattern in ("chromedriver", "chromium"):
        cmd = ["pkill", "-9", "-f", pattern]
        if uid:
            cmd = ["pkill", "-9", "-u", uid, "-f", pattern]
        try:
            subprocess.run(
                cmd, timeout=5,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except Exception:
            pass


# ─── STATE ─────────────────────────────────────────────────────────────────

@dataclass
class Account:
    username: str
    next_available: Optional[datetime] = None
    last_result: str = ""
    last_success_at: Optional[datetime] = None
    cooldown_notified: bool = False
    status: str = ""
    fail_count: int = 0


class StateStore:
    def __init__(self, path: str, max_failures: int = 10):
        self.path = path
        self.lock = threading.Lock()
        self.accounts: List[Account] = []
        self.mode: Mode = CONFIG.mode
        self.interval: int = CONFIG.interval_minutes
        self.max_failures = max_failures

    def add(self, username: str) -> bool:
        u = normalize_username(username)
        with self.lock:
            if any(a.username.lower() == u.lower() for a in self.accounts):
                return False
            self.accounts.append(Account(username=u))
            self._save_locked()
            return True

    def remove(self, username: str) -> bool:
        u = normalize_username(username)
        with self.lock:
            before = len(self.accounts)
            self.accounts = [a for a in self.accounts if a.username.lower() != u.lower()]
            if len(self.accounts) != before:
                self._save_locked()
                return True
            return False

    def all_accounts(self) -> List[Account]:
        with self.lock:
            return list(self.accounts)

    def due_accounts(self, now: datetime) -> List[Account]:
        with self.lock:
            return [
                a for a in self.accounts
                if not (a.next_available and now < a.next_available)
                and a.status != "PAUSED"
            ]

    def toggle_mode(self) -> Mode:
        with self.lock:
            self.mode = Mode.ONESHOT if self.mode == Mode.AUTO else Mode.AUTO
            self._save_locked()
            return self.mode

    def resume_account(self, username: str) -> bool:
        u = normalize_username(username)
        with self.lock:
            for a in self.accounts:
                if a.username.lower() == u.lower():
                    if a.status == "PAUSED":
                        a.status = ""
                        a.fail_count = 0
                        a.next_available = None
                        a.cooldown_notified = False
                        self._save_locked()
                        return True
                    return False
            return False

    def mark_result(self, username: str, result: str,
                    status: str, cooldown_min: int) -> Tuple[str, bool]:
        now = datetime.now()
        just_paused = False
        new_status = status
        with self.lock:
            for a in self.accounts:
                if a.username.lower() == username.lower():
                    a.last_result = result
                    a.status = status
                    if status == "SUCCESS":
                        a.fail_count = 0
                        a.next_available = now + timedelta(minutes=cooldown_min)
                        a.last_success_at = now
                        a.cooldown_notified = False
                    elif status == "UNKNOWN":
                        a.fail_count = 0
                        a.next_available = now + timedelta(minutes=cooldown_min)
                        a.cooldown_notified = False
                    elif status == "FAILED":
                        a.fail_count += 1
                        if a.fail_count >= self.max_failures:
                            a.status = "PAUSED"
                            a.next_available = None
                            just_paused = True
                        else:
                            backoff = min(a.fail_count * 2, 15)
                            a.next_available = now + timedelta(minutes=backoff)
                            a.cooldown_notified = False
                    new_status = a.status
                    self._save_locked()
                    return new_status, just_paused
        return status, False

    def check_cooldown_notifications(self) -> List[str]:
        now = datetime.now()
        fired = []
        with self.lock:
            for a in self.accounts:
                if a.cooldown_notified:
                    continue
                if a.next_available and now >= a.next_available:
                    a.cooldown_notified = True
                    fired.append(a.username)
            if fired:
                self._save_locked()
        return fired

    def _save_locked(self):
        try:
            data = {
                "mode": self.mode.value,
                "interval": self.interval,
                "accounts": [
                    {
                        "username": a.username,
                        "next_available": a.next_available.isoformat() if a.next_available else None,
                        "last_result": a.last_result,
                        "last_success_at": a.last_success_at.isoformat() if a.last_success_at else None,
                        "cooldown_notified": a.cooldown_notified,
                        "status": a.status,
                        "fail_count": a.fail_count,
                    }
                    for a in self.accounts
                ],
            }
            parent = os.path.dirname(self.path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except Exception:
                    pass
            if os.path.exists(self.path):
                valid_main = False
                try:
                    with open(self.path, encoding="utf-8") as f:
                        json.load(f)
                    valid_main = True
                except Exception:
                    valid_main = False
                if valid_main:
                    try:
                        shutil.copy2(self.path, self.path + ".bak")
                    except Exception:
                        log.warning("backup state fail", exc_info=True)
                else:
                    log.warning("main state không parse được — giữ nguyên .bak")
            os.replace(tmp, self.path)
        except Exception:
            log.exception("save_state lỗi")

    def load(self):
        for path in (self.path, self.path + ".bak"):
            if not os.path.exists(path):
                continue
            try:
                with open(path, encoding="utf-8") as f:
                    data = json.load(f)
                with self.lock:
                    try:
                        self.mode = Mode(data.get("mode", "auto"))
                    except ValueError:
                        self.mode = Mode.AUTO
                    self.interval = int(data.get("interval", 15))
                    accounts = []
                    for d in data.get("accounts", []):
                        a = Account(
                            username=d["username"],
                            last_result=d.get("last_result", ""),
                            cooldown_notified=d.get("cooldown_notified", False),
                            status=d.get("status", ""),
                            fail_count=int(d.get("fail_count", 0)),
                        )
                        if d.get("next_available"):
                            a.next_available = datetime.fromisoformat(d["next_available"])
                        if d.get("last_success_at"):
                            a.last_success_at = datetime.fromisoformat(d["last_success_at"])
                        accounts.append(a)
                    self.accounts = accounts
                if path != self.path:
                    log.warning("loaded từ BACKUP %s (main corrupt) — %d accounts",
                                path, len(self.accounts))
                else:
                    log.info("loaded %d accounts từ %s", len(self.accounts), path)
                return
            except Exception:
                log.warning("load %s lỗi — thử nguồn kế tiếp", path, exc_info=True)
        log.info("không load được state — dùng rỗng")


STATE = StateStore(STATE_FILE, max_failures=CONFIG.max_failures)


# ─── STARTUP CHECK ─────────────────────────────────────────────────────────

def _init_state_file():
    path = STATE_FILE
    if path.startswith("/tmp/") or path == "/tmp":
        log.warning(
            "STATE_FILE=%s nằm trong /tmp — dữ liệu sẽ MẤT khi container restart. "
            "Trên Render hãy mount Persistent Disk và đặt STATE_FILE=/data/state.json",
            path)
    parent = os.path.dirname(path) or "."
    try:
        os.makedirs(parent, exist_ok=True)
    except Exception as exc:
        log.error("Không tạo được thư mục %s cho STATE_FILE: %s", parent, exc)
        raise
    probe = path + ".probe"
    try:
        with open(probe, "w", encoding="utf-8") as f:
            f.write("ok")
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
        with open(probe, encoding="utf-8") as f:
            assert f.read() == "ok"
        os.remove(probe)
    except Exception as exc:
        log.error("STATE_FILE=%s không đọc/ghi được: %s", path, exc)
        raise
    log.info("STATE_FILE=%s OK (parent=%s)", path, parent)


# ─── SELENIUM ──────────────────────────────────────────────────────────────

STEALTH_JS = """
Object.defineProperty(navigator, 'webdriver', {get: () => undefined});
Object.defineProperty(navigator, 'languages', {get: () => ['en-US', 'en']});
window.chrome = window.chrome || { runtime: {} };
"""

NETWORK_HOOK_JS = """
(function() {
    try {
        window.__fblog = [];
        const save = (entry) => {
            try {
                window.__fblog.push(entry);
                let stored = [];
                try { stored = JSON.parse(sessionStorage.getItem('__fblog') || '[]'); } catch(e) {}
                stored.push(entry);
                if (stored.length > 200) stored = stored.slice(-200);
                sessionStorage.setItem('__fblog', JSON.stringify(stored));
            } catch(e) {}
        };
        const _fetch = window.fetch;
        if (_fetch) {
            window.fetch = async function(...args) {
                const req = args[1] || {};
                const entry = {
                    t: Date.now(),
                    url: typeof args[0] === 'string' ? args[0] : (args[0] && args[0].url) || '',
                    method: req.method || 'GET',
                    body: (typeof req.body === 'string') ? req.body.slice(0, 3000) : null,
                    headers: req.headers ? JSON.stringify(req.headers).slice(0, 1500) : null,
                };
                try {
                    const r = await _fetch.apply(this, args);
                    entry.status = r.status;
                    try {
                        const clone = r.clone();
                        const body = await clone.text();
                        entry.resp = body.slice(0, 2000);
                    } catch(e) {}
                    save(entry);
                    return r;
                } catch(e) {
                    entry.error = String(e);
                    save(entry);
                    throw e;
                }
            };
        }
        const _open = XMLHttpRequest.prototype.open;
        const _send = XMLHttpRequest.prototype.send;
        const _setHeader = XMLHttpRequest.prototype.setRequestHeader;
        XMLHttpRequest.prototype.open = function(m, u) {
            this.__m = m; this.__u = u; this.__h = {};
            return _open.apply(this, arguments);
        };
        XMLHttpRequest.prototype.setRequestHeader = function(k, v) {
            try { this.__h[k] = v; } catch(e) {}
            return _setHeader.apply(this, arguments);
        };
        XMLHttpRequest.prototype.send = function(b) {
            const entry = {
                t: Date.now(),
                url: this.__u,
                method: this.__m,
                body: (typeof b === 'string') ? b.slice(0, 3000) : null,
                headers: JSON.stringify(this.__h || {}).slice(0, 1500),
            };
            this.addEventListener('load', () => {
                entry.status = this.status;
                entry.resp = (this.responseText || '').slice(0, 2000);
                save(entry);
            });
            this.addEventListener('error', () => {
                entry.error = 'xhr_error';
                save(entry);
            });
            return _send.apply(this, arguments);
        };
    } catch(e) {}
})();
"""


def dump_network_log(driver) -> Optional[str]:
    if not driver_alive(driver):
        return None
    try:
        raw = driver.execute_script(
            "try { return sessionStorage.getItem('__fblog') || '[]'; } catch(e) { return '[]'; }"
        )
        return raw
    except Exception:
        return None


def create_driver(headless: bool, page_load_timeout: int,
                  script_timeout: int, implicit_wait: int):
    options = uc.ChromeOptions()
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    if headless:
        options.add_argument("--headless=new")
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_argument("--lang=en-US")
    options.add_argument("--disable-gpu")
    options.add_argument("--disable-software-rasterizer")
    options.add_argument("--disable-accelerated-2d-canvas")
    options.add_argument("--disable-accelerated-video-decode")
    options.add_argument("--disable-extensions")
    options.add_argument("--disable-background-networking")
    options.add_argument("--disable-sync")
    options.add_argument("--disable-translate")
    options.add_argument("--disable-default-apps")
    options.add_argument("--no-first-run")
    options.add_argument("--mute-audio")
    options.add_argument("--autoplay-policy=user-gesture-required")
    options.add_argument("--renderer-process-limit=1")
    options.add_argument("--js-flags=--max-old-space-size=64")
    options.add_argument("--window-size=800,600")
    options.add_argument(
        "--disable-features=Translate,BackForwardCache,AcceptCHFrame,"
        "MediaRouter,OptimizationHints,CalculateNativeWinOcclusion,"
        "InterestFeedContentSuggestions,WebRtcHideLocalIpsWithMdns"
    )
    options.add_argument("--disable-backgrounding-occluded-windows")
    options.add_argument("--disable-renderer-backgrounding")
    options.add_argument("--disable-ipc-flooding-protection")

    profile_dir = os.environ.get("CHROME_PROFILE_DIR", "/tmp/chrome-profile")
    options.add_argument(f"--user-data-dir={profile_dir}")

    options.add_experimental_option("prefs", {
        "profile.managed_default_content_settings.images": 2,
        "profile.default_content_setting_values.notifications": 2,
        "profile.default_content_setting_values.media_stream_mic": 2,
        "profile.default_content_setting_values.media_stream_camera": 2,
        "profile.default_content_setting_values.geolocation": 2,
    })

    driver = uc.Chrome(
        options=options,
        driver_executable_path=os.environ.get("CHROMEDRIVER_PATH", "/usr/bin/chromedriver"),
        browser_executable_path=os.environ.get("CHROME_BIN", "/usr/bin/chromium"),
        version_main=None,
    )
    driver.set_page_load_timeout(page_load_timeout)
    driver.set_script_timeout(script_timeout)
    driver.implicitly_wait(implicit_wait)
    try:
        driver.execute_cdp_cmd("Page.addScriptToEvaluateOnNewDocument",
                               {"source": NETWORK_HOOK_JS})
        driver.execute_cdp_cmd("Page.addScriptToEvaluateOnNewDocument",
                               {"source": STEALTH_JS})
    except Exception:
        log.warning("CDP inject lỗi", exc_info=True)
    log.info("driver ready")
    return driver


def _driver_pid(driver) -> Optional[int]:
    try:
        svc = driver.service
        return svc.process.pid if svc and svc.process else None
    except Exception:
        return None


def kill_driver(driver) -> None:
    if driver is None:
        return
    pid = _driver_pid(driver)
    try:
        driver.quit()
    except Exception:
        pass
    if pid:
        try:
            subprocess.run(
                ["pkill", "-9", "-P", str(pid)],
                timeout=5, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except Exception:
            pass
        try:
            os.kill(pid, signal.SIGKILL)
        except Exception:
            pass


def driver_alive(driver) -> bool:
    if driver is None:
        return False
    try:
        _ = driver.title
        return True
    except (InvalidSessionIdException, NoSuchWindowException, WebDriverException):
        return False
    except Exception:
        return False


def wait_cloudflare(driver, timeout: int = 30) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            t = driver.title.lower()
        except Exception:
            return
        if "just a moment" not in t and "attention required" not in t:
            return
        time.sleep(1)


# ─── DOM HELPERS ───────────────────────────────────────────────────────────

_UC = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
_LC = "abcdefghijklmnopqrstuvwxyz"


def _xpath_text_or(variants):
    parts = []
    for v in variants:
        vv = v.lower().replace("'", "")
        parts.append(
            "contains(translate(normalize-space(.), '%s', '%s'), '%s')"
            % (_UC, _LC, vv)
        )
    return "//*[" + " or ".join(parts) + "]"


def _try_click_here(driver, xpath, allow_long=False):
    try:
        els = driver.find_elements(By.XPATH, xpath)
    except Exception:
        return False
    for el in els:
        try:
            if not el.is_displayed():
                continue
            t = (el.text or "").strip()
            target = driver.execute_script(
                "return arguments[0].closest('button, a, [role=\"button\"], [onclick]');", el)
            if target is not None:
                driver.execute_script("arguments[0].click();", target)
                return True
            if not allow_long and len(t) > 45:
                continue
            driver.execute_script("arguments[0].click();", el)
            return True
        except Exception:
            continue
    return False


def _click_text_anywhere(driver, variants) -> bool:
    if not driver_alive(driver):
        return False
    xpath = _xpath_text_or(variants)
    driver.switch_to.default_content()
    if _try_click_here(driver, xpath):
        return True
    try:
        n = len(driver.find_elements(By.TAG_NAME, "iframe"))
    except Exception:
        n = 0
    for i in range(n):
        try:
            driver.switch_to.default_content()
            frames = driver.find_elements(By.TAG_NAME, "iframe")
            if i >= len(frames):
                break
            driver.switch_to.frame(frames[i])
        except Exception:
            continue
        if _try_click_here(driver, xpath):
            try:
                driver.switch_to.default_content()
            except Exception:
                pass
            return True
    try:
        driver.switch_to.default_content()
    except Exception:
        pass
    return False


def _has_text_anywhere(driver, variants) -> bool:
    if not driver_alive(driver):
        return False
    xpath = _xpath_text_or(variants)
    driver.switch_to.default_content()
    try:
        for el in driver.find_elements(By.XPATH, xpath):
            try:
                if el.is_displayed():
                    return True
            except Exception:
                continue
    except Exception:
        pass
    try:
        n = len(driver.find_elements(By.TAG_NAME, "iframe"))
    except Exception:
        n = 0
    for i in range(n):
        try:
            driver.switch_to.default_content()
            frames = driver.find_elements(By.TAG_NAME, "iframe")
            if i >= len(frames):
                break
            driver.switch_to.frame(frames[i])
            for el in driver.find_elements(By.XPATH, xpath):
                try:
                    if el.is_displayed():
                        driver.switch_to.default_content()
                        return True
                except Exception:
                    continue
        except Exception:
            continue
    try:
        driver.switch_to.default_content()
    except Exception:
        pass
    return False


def _click_smallest_text_anywhere(driver, variants) -> bool:
    if not driver_alive(driver):
        return False
    xpath = _xpath_text_or(variants)

    def try_here():
        best = None
        try:
            els = driver.find_elements(By.XPATH, xpath)
        except Exception:
            return False
        for el in els:
            try:
                if not el.is_displayed():
                    continue
                t = (el.text or "").strip()
                if not t:
                    continue
                if best is None or len(t) < len(best[1]):
                    best = (el, t)
            except Exception:
                continue
        if best:
            try:
                driver.execute_script("arguments[0].click();", best[0])
                return True
            except Exception:
                return False
        return False

    driver.switch_to.default_content()
    if try_here():
        return True
    try:
        n = len(driver.find_elements(By.TAG_NAME, "iframe"))
    except Exception:
        n = 0
    for i in range(n):
        try:
            driver.switch_to.default_content()
            frames = driver.find_elements(By.TAG_NAME, "iframe")
            if i >= len(frames):
                break
            driver.switch_to.frame(frames[i])
        except Exception:
            continue
        if try_here():
            try:
                driver.switch_to.default_content()
            except Exception:
                pass
            return True
    try:
        driver.switch_to.default_content()
    except Exception:
        pass
    return False


# ─── REWARDED AD ───────────────────────────────────────────────────────────

def handle_rewarded_ad(driver, max_wait: int = 150,
                       after_submit: bool = False) -> str:
    start = time.time()
    end = start + max_wait
    detect_deadline = start + (20 if after_submit else 6)
    saw_ad = False
    last_log = 0

    while time.time() < end:
        if not driver_alive(driver):
            log.warning("ad: driver chết — dừng")
            return "timeout"

        if _has_text_anywhere(driver, ["Đã cấp phần thưởng",
                                       "đã cấp phần thưởng",
                                       "reward granted"]):
            log.info("ad: Đã cấp phần thưởng")
            _click_smallest_text_anywhere(
                driver,
                ["Đã cấp phần thưởng", "đã cấp phần thưởng", "reward granted"])
            time.sleep(1)
            return "rewarded"

        if _click_text_anywhere(driver,
                                ["Xem một quảng cáo ngắn", "Xem quảng cáo",
                                 "Watch a short ad", "Watch ad"]):
            log.info("ad: click 'Xem một quảng cáo ngắn'")
            saw_ad = True
            time.sleep(1.5)
            continue

        if _click_text_anywhere(driver, ["Tiếp tục", "Continue"]):
            log.info("ad: click 'Tiếp tục'")
            saw_ad = True
            time.sleep(1.5)
            continue

        if _has_text_anywhere(driver, ["Bỏ qua phần thưởng"]):
            saw_ad = True
            time.sleep(1)
            continue

        if not saw_ad and time.time() > detect_deadline:
            return "none"

        if time.time() - last_log > 15:
            last_log = time.time()
            log.info("ad: chờ... (%.0fs)", time.time() - start)

        time.sleep(1)

    log.warning("ad: timeout %ss", max_wait)
    return "timeout"


# ─── 6-STEP FLOW ───────────────────────────────────────────────────────────

def flow_search(driver, username) -> bool:
    try:
        input_el = WebDriverWait(driver, 20).until(
            EC.presence_of_element_located(
                (By.CSS_SELECTOR,
                 'input[name="username"], input[type="text"], #username'))
        )
    except TimeoutException:
        return False
    try:
        input_el.clear()
        input_el.send_keys(username)
        time.sleep(0.5)
    except Exception:
        return False

    ok = _click_text_anywhere(driver,
                              ["Tìm kiếm", "Search", "Tìm", "Kiểm tra",
                               "Tiếp tục", "Continue"])
    if not ok:
        try:
            input_el.send_keys(Keys.ENTER)
        except Exception:
            pass
    return True


def flow_select_account(driver, username, max_wait=90) -> bool:
    end = time.time() + max_wait
    bare = username.lstrip("@").lower()

    while time.time() < end:
        if not driver_alive(driver):
            log.warning("select: driver chết — dừng")
            return False

        try:
            driver.switch_to.default_content()
            els = driver.find_elements(
                By.XPATH,
                f"//*[contains(translate(normalize-space(.), '{_UC}', '{_LC}'), '{bare}')]"
            )
        except Exception:
            els = []

        exact = None
        near = None
        for el in els:
            try:
                if not el.is_displayed():
                    continue
                t = (el.text or "").strip().lower().lstrip("@")
                if t == bare:
                    exact = el
                    break
                if near is None and bare in t and len(t) < 80:
                    near = el
            except Exception:
                continue

        target = exact or near
        if target is not None:
            try:
                wrapper = driver.execute_script(
                    "return arguments[0].closest('button, a, [role=\"button\"],"
                    " [onclick], li, div[class*=\"item\"], div[class*=\"card\"]');",
                    target)
                driver.execute_script("arguments[0].click();", wrapper or target)
                log.info("đã chọn acc %s", username)
                return True
            except Exception:
                continue
        time.sleep(1.5)
    return False


def flow_confirm(driver) -> bool:
    ok = _click_text_anywhere(driver,
                              ["Xác nhận", "Sử dụng dịch vụ", "Confirm",
                               "Tiếp tục", "Continue", "Dùng dịch vụ"])
    if ok:
        log.info("bấm xác nhận")
    return ok


def _wait_for_confirm(driver, timeout: int = 15) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        if not driver_alive(driver):
            return False
        if _has_text_anywhere(driver, ["Hoàn tất", "hoàn tất", "Thành công",
                                       "thành công", "Đã gửi", "đã gửi",
                                       "Complete", "Success", "Done"]):
            return True
        time.sleep(1)
    return False


def flow_process(driver, max_wait=180) -> Tuple[str, str]:
    ad = handle_rewarded_ad(driver, max_wait=120, after_submit=False)
    if ad == "rewarded":
        log.info("ad trước xử lý đã nhận thưởng")

    end = time.time() + max_wait
    while time.time() < end:
        if not driver_alive(driver):
            return "FAILED", "driver chết giữa xử lý"

        if _has_text_anywhere(driver,
                              ["Hoàn tất", "hoàn tất", "Thành công",
                               "thành công", "Đã gửi", "đã gửi",
                               "Complete", "Success", "Done"]):
            return "SUCCESS", "hoàn tất"

        if _has_text_anywhere(driver, ["Xem một quảng cáo ngắn",
                                       "Bỏ qua phần thưởng",
                                       "Tiếp tục"]):
            r = handle_rewarded_ad(driver, max_wait=150, after_submit=True)
            if r == "rewarded":
                if _wait_for_confirm(driver, timeout=15):
                    return "SUCCESS", "hoàn tất sau ad"
                return "UNKNOWN", "ad rewarded — chưa thấy xác nhận, cần kiểm tra thủ công"
            if r == "timeout":
                return "FAILED", "ad timeout"
        time.sleep(1)

    r = handle_rewarded_ad(driver, max_wait=30, after_submit=True)
    if r == "rewarded":
        if _wait_for_confirm(driver, timeout=10):
            return "SUCCESS", "hoàn tất sau ad"
        return "UNKNOWN", "ad rewarded — chưa thấy xác nhận, cần kiểm tra thủ công"
    return "FAILED", "không thấy xác nhận"


def run_account_flow(driver, site_url: str, username: str) -> Tuple[str, str]:
    try:
        driver.get(site_url)
    except TimeoutException:
        log.warning("%s: page load timeout", username)
    except WebDriverException as exc:
        return "FAILED", f"không mở được: {exc}"

    if not driver_alive(driver):
        return "FAILED", "driver chết sau khi mở trang"

    wait_cloudflare(driver, 30)

    ad = handle_rewarded_ad(driver, max_wait=60, after_submit=False)
    if ad == "timeout":
        return "FAILED", "gate ad timeout"
    if ad == "rewarded":
        log.info("%s: đã xử lý gate ad trước form", username)

    if not flow_search(driver, username):
        return "FAILED", "không thấy ô nhập"

    if not flow_select_account(driver, username):
        return "FAILED", "không chọn được acc"

    if not flow_confirm(driver):
        log.warning("%s: không thấy nút xác nhận (tiếp tục)", username)

    return flow_process(driver)


# ─── WORKER ────────────────────────────────────────────────────────────────

class BoostWorker(threading.Thread):
    def __init__(self, config: Config, on_result, on_notify, on_dump=None):
        super().__init__(daemon=True, name="worker")
        self.config = config
        self.on_result = on_result
        self.on_notify = on_notify
        self.on_dump = on_dump

        self._stop_evt = threading.Event()
        self._pause = threading.Event()
        self._trigger = threading.Event()

        self._driver = None
        self._consecutive_driver_failures = 0

        self._ram_paused = False
        self._ram_notified = False

        self.running = False
        self.busy = False
        self.current = ""

    def stop(self): self._stop_evt.set()
    def pause(self): self._pause.set()
    def resume(self): self._pause.clear()
    def trigger_now(self): self._trigger.set()

    def _check_ram_gate(self):
        avail = get_available_ram_mb()
        if avail is None:
            return
        low = avail < MIN_FREE_RAM_MB
        if low and not self._ram_paused:
            self._ram_paused = True
            log.warning("RAM thấp (%d MB < %d MB) — tạm dừng nhận tác vụ",
                        avail, MIN_FREE_RAM_MB)
            if not self._ram_notified:
                self._ram_notified = True
                try:
                    self.on_notify(
                        f"⚠️ RAM thấp ({avail} MB còn trống) — tạm dừng nhận tác vụ")
                except Exception:
                    pass
        elif not low and self._ram_paused:
            self._ram_paused = False
            self._ram_notified = False
            log.info("RAM ổn (%d MB trống) — tiếp tục", avail)
            try:
                self.on_notify(f"✅ RAM ổn ({avail} MB trống) — tiếp tục nhận tác vụ")
            except Exception:
                pass

    def run(self):
        self.running = True
        log.info("worker start")
        try:
            while not self._stop_evt.is_set():
                self._check_ram_gate()

                if self._pause.is_set() or self._ram_paused:
                    time.sleep(1)
                    continue

                if self._trigger.is_set():
                    self._trigger.clear()
                    due = STATE.all_accounts()
                    self._run_batch(due, manual=True)
                    continue

                if STATE.mode == Mode.AUTO:
                    due = STATE.due_accounts(datetime.now())
                    if due:
                        self._run_batch(due, manual=False)
                        continue

                fired = STATE.check_cooldown_notifications()
                for u in fired:
                    try:
                        self.on_notify(f"✅ {u} sẵn sàng buff tiếp")
                    except Exception:
                        log.warning("notify lỗi", exc_info=True)

                time.sleep(0.5)
        finally:
            kill_driver(self._driver)
            self._driver = None
            cleanup_stuck_chrome()
            self.running = False
            log.info("worker dừng")

    def _ensure_driver(self):
        if self._driver is not None and driver_alive(self._driver):
            return
        if self._driver is not None:
            log.warning("driver chết — recreate")
            kill_driver(self._driver)
            self._driver = None
        cleanup_stuck_chrome()
        for attempt in range(1, 3):
            try:
                self._driver = create_driver(
                    self.config.headless,
                    self.config.page_load_timeout,
                    self.config.script_timeout,
                    self.config.implicit_wait,
                )
                self._consecutive_driver_failures = 0
                return
            except Exception as exc:
                log.error("driver fail lần %d: %r", attempt, exc)
                time.sleep(3)
        raise RuntimeError("không tạo được driver")

    def _run_batch(self, accounts: List[Account], manual: bool):
        self.busy = True
        results = []
        try:
            for acc in accounts:
                if self._stop_evt.is_set():
                    break
                while self._pause.is_set() and not self._stop_evt.is_set():
                    time.sleep(1)
                if self._stop_evt.is_set():
                    break

                self._check_ram_gate()
                if self._ram_paused:
                    results.append("worker: ⚠️ RAM thấp — tạm dừng nhận tác vụ")
                    break

                if acc.status == "PAUSED":
                    if manual:
                        results.append(
                            f"{acc.username}: ⏸ PAUSED — /resume @user để mở")
                    continue

                now = datetime.now()
                if acc.next_available and now < acc.next_available:
                    if manual:
                        results.append(
                            f"{acc.username}: ⏳ còn {fmt_td(acc.next_available - now)}")
                    continue

                self.current = acc.username
                statuses = []
                per_site = []

                try:
                    self._ensure_driver()
                except Exception as exc:
                    log.error("không tạo được driver cho %s: %s", acc.username, exc)
                    results.append(f"{acc.username}: FAILED - driver: {exc}")
                    self.current = ""
                    continue

                try:
                    for site in self.config.sites:
                        if self._stop_evt.is_set():
                            statuses.append((site["name"], "FAILED", "stop"))
                            break
                        st, msg = run_account_flow(
                            self._driver, site["url"], acc.username)
                        statuses.append((site["name"], st, msg))
                        per_site.append(f"{site['name']}: {st} - {msg}")
                finally:
                    # Dump network log trước khi kill driver
                    if self.on_dump and self._driver is not None and driver_alive(self._driver):
                        try:
                            dump = dump_network_log(self._driver)
                            if dump and dump != "[]":
                                self.on_dump(acc.username, dump)
                        except Exception:
                            log.warning("dump network lỗi", exc_info=True)
                    # Đóng hoàn toàn Chrome sau khi xong account
                    if self._driver is not None:
                        kill_driver(self._driver)
                        self._driver = None
                    cleanup_stuck_chrome()
                self.current = ""

                if any(st == "FAILED" for _, st, _ in statuses):
                    overall = "FAILED"
                elif any(st == "UNKNOWN" for _, st, _ in statuses):
                    overall = "UNKNOWN"
                else:
                    overall = "SUCCESS"

                combined = "; ".join(per_site)
                new_status, just_paused = STATE.mark_result(
                    acc.username, combined,
                    status=overall,
                    cooldown_min=self.config.interval_minutes)

                if just_paused:
                    try:
                        self.on_notify(
                            f"⚠️ {acc.username} đã bị PAUSED sau {acc.fail_count} lần fail liên tiếp.\n"
                            f"nguyên nhân: {combined[:120]}\n"
                            f"dùng /resume {acc.username} để mở lại."
                        )
                    except Exception:
                        log.warning("notify pause lỗi", exc_info=True)

                results.append(f"{acc.username}: {overall} — {combined}")

                if overall == "FAILED":
                    self._consecutive_driver_failures += 1
                elif overall == "SUCCESS":
                    self._consecutive_driver_failures = 0

                time.sleep(2)
        finally:
            if self._driver is not None:
                kill_driver(self._driver)
                self._driver = None
                cleanup_stuck_chrome()
            self.busy = False
            self.on_result(results, manual)


# ─── MENU ──────────────────────────────────────────────────────────────────

def build_menu(worker: BoostWorker) -> Tuple[str, InlineKeyboardMarkup]:
    now = datetime.now()
    if worker._pause.is_set():
        status = "⏸ paused"
    elif worker._ram_paused:
        status = "⚠️ RAM thấp — tạm dừng"
    elif worker.busy:
        status = f"🔄 đang chạy {worker.current}" if worker.current else "🔄 đang xử lý"
    elif worker.running:
        status = "✅ chạy"
    else:
        status = "⛔ dừng"

    accounts = STATE.all_accounts()
    lines = [
        "🤖 Bot buff TikTok",
        "════════════════════",
        f"worker: {status}",
        f"mode: {STATE.mode.value.upper()}",
        f"cooldown: {CONFIG.interval_minutes} phút/acc",
        f"accounts: {len(accounts)}",
        "",
    ]

    if not accounts:
        lines.append("chưa có account nào — bấm ➕ Thêm")
    else:
        for a in accounts:
            if a.status == "PAUSED":
                lines.append(f"  ⏸ {a.username}: PAUSED ({a.fail_count} fail) — /resume @user")
                if a.last_result:
                    lines.append(f"     {a.last_result[:60]}")
                continue
            icon = {"SUCCESS": "✅", "FAILED": "❌", "UNKNOWN": "❓"}.get(a.status, "⏸")
            if a.next_available and now < a.next_available:
                lines.append(f"  ⏳ {a.username}: còn {fmt_td(a.next_available - now)}")
            else:
                lines.append(f"  {icon} {a.username}: sẵn sàng")
            if a.last_result:
                lines.append(f"     {a.last_result[:60]}")

    pause_label = "▶️ Resume" if worker._pause.is_set() else "⏸ Pause"
    pause_cb = "resume" if worker._pause.is_set() else "pause"

    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔄 Refresh", callback_data="refresh"),
            InlineKeyboardButton("🚀 Boost ngay", callback_data="boost"),
        ],
        [
            InlineKeyboardButton(pause_label, callback_data=pause_cb),
            InlineKeyboardButton(
                f"🔁 Mode: {STATE.mode.value.upper()}",
                callback_data="toggle_mode"),
        ],
        [
            InlineKeyboardButton("➕ Thêm acc", callback_data="add_acc"),
            InlineKeyboardButton("➖ Xoá acc", callback_data="rm_acc"),
        ],
        [
            InlineKeyboardButton("🛑 Shutdown", callback_data="shutdown"),
        ],
    ])
    return "\n".join(lines), kb


# ─── TELEGRAM SAFE HELPERS ─────────────────────────────────────────────────

async def _safe_reply(update: Update, text: str, reply_markup=None):
    try:
        if update.message:
            await update.message.reply_text(text, reply_markup=reply_markup)
    except Exception as exc:
        log.warning("reply_text lỗi: %s", exc)


async def _safe_answer(q, text: Optional[str] = None, show_alert: bool = False):
    if getattr(q, "_answered_by_us", False):
        log.debug("_safe_answer: bỏ qua, đã answer rồi")
        return
    try:
        await q.answer(text, show_alert=show_alert)
    except Exception as exc:
        log.debug("q.answer lỗi: %s", exc)
    finally:
        try:
            q._answered_by_us = True
        except Exception:
            pass


async def _safe_edit(q, text: str, reply_markup=None):
    try:
        await q.edit_message_text(text, reply_markup=reply_markup)
        return
    except Exception as exc:
        s = str(exc)
        if "Message is not modified" in s:
            return
        log.warning("edit_message_text lỗi: %s", exc)
    try:
        if q.message:
            await q.message.reply_text(text, reply_markup=reply_markup)
    except Exception:
        log.warning("fallback reply_text lỗi", exc_info=True)


# ─── BOT HANDLERS ──────────────────────────────────────────────────────────

def auth(func):
    @functools.wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        chat = update.effective_chat
        user = update.effective_user
        if chat is None or user is None:
            return
        if chat.id != CONFIG.allowed_chat_id or user.id != CONFIG.allowed_user_id:
            try:
                if update.message:
                    await update.message.reply_text("unauthorized.")
            except Exception:
                pass
            return
        return await func(update, context)
    return wrapper


@auth
async def h_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["waiting"] = None
    text, kb = build_menu(context.bot_data["worker"])
    await _safe_reply(update, text, reply_markup=kb)


@auth
async def h_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await _safe_reply(update,
                          "dùng: /add @user1 @user2 ...\nhoặc link tiktok.com/@user")
        return
    added, skipped = [], []
    for raw in context.args:
        if STATE.add(raw):
            added.append(normalize_username(raw))
        else:
            skipped.append(raw)
    lines = []
    if added:
        lines.append("➕ đã thêm: " + ", ".join(added))
    if skipped:
        lines.append("⏭ bỏ qua (đã có): " + ", ".join(skipped))
    await _safe_reply(update, "\n".join(lines) or "không có gì thay đổi")


@auth
async def h_remove(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await _safe_reply(update, "dùng: /remove @user")
        return
    removed, miss = [], []
    for raw in context.args:
        if STATE.remove(raw):
            removed.append(normalize_username(raw))
        else:
            miss.append(raw)
    lines = []
    if removed:
        lines.append("➖ đã xoá: " + ", ".join(removed))
    if miss:
        lines.append("❓ không có: " + ", ".join(miss))
    await _safe_reply(update, "\n".join(lines) or "không đổi")


@auth
async def h_boost(update: Update, context: ContextTypes.DEFAULT_TYPE):
    w: BoostWorker = context.bot_data["worker"]
    if not w.running:
        await _safe_reply(update, "worker chưa chạy.")
        return
    w.trigger_now()
    await _safe_reply(update, "🚀 đã kích hoạt boost.")


@auth
async def h_pause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.bot_data["worker"].pause()
    await _safe_reply(update, "⏸ đã pause.")


@auth
async def h_resume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if context.args:
        lines = []
        for raw in context.args:
            u = normalize_username(raw)
            if STATE.resume_account(u):
                lines.append(f"▶️ đã mở lại {u}")
            else:
                lines.append(f"❓ không có hoặc không PAUSED: {u}")
        await _safe_reply(update, "\n".join(lines))
        return
    context.bot_data["worker"].resume()
    await _safe_reply(update, "▶️ đã resume.")


@auth
async def h_recreate(update: Update, context: ContextTypes.DEFAULT_TYPE):
    w: BoostWorker = context.bot_data["worker"]
    if not w.running:
        await _safe_reply(update, "worker chưa chạy.")
        return
    if w.busy:
        await _safe_reply(update, "đang busy — thử lại sau.")
        return
    kill_driver(w._driver)
    w._driver = None
    cleanup_stuck_chrome()
    await _safe_reply(update, "♻️ đã xoá driver cũ + dọn process.")


@auth
async def h_shutdown(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _safe_reply(update, "🛑 đang tắt...")
    context.bot_data["worker"].stop()
    context.bot_data["stop_evt"].set()


@auth
async def h_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _safe_reply(update,
        "Lệnh:\n"
        "/menu — mở menu\n"
        "/add @user1 @user2 — thêm account\n"
        "/remove @user — xoá account\n"
        "/boost — boost ngay các acc đến hạn\n"
        "/pause / /resume — pause/resume worker\n"
        "/resume @user — mở lại account bị PAUSED\n"
        "/recreate — tạo lại driver\n"
        "/shutdown")


# ─── CALLBACK ──────────────────────────────────────────────────────────────

async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if q is None or q.message is None:
        return
    if (q.message.chat.id != CONFIG.allowed_chat_id
            or (q.from_user and q.from_user.id != CONFIG.allowed_user_id)):
        await _safe_answer(q, "unauthorized", show_alert=True)
        return

    data = q.data
    w: BoostWorker = context.bot_data["worker"]

    if data == "boost" and not w.running:
        await _safe_answer(q, "worker chưa chạy", show_alert=True)
        return

    await _safe_answer(q)

    if data == "refresh":
        text, kb = build_menu(w)
        await _safe_edit(q, text, reply_markup=kb)

    elif data == "boost":
        w.trigger_now()
        text, kb = build_menu(w)
        await _safe_edit(q, text + "\n\n🚀 đã kích hoạt boost", reply_markup=kb)

    elif data in ("pause", "resume"):
        w.pause() if data == "pause" else w.resume()
        text, kb = build_menu(w)
        await _safe_edit(q, text, reply_markup=kb)

    elif data == "toggle_mode":
        STATE.toggle_mode()
        text, kb = build_menu(w)
        await _safe_edit(q, text, reply_markup=kb)

    elif data == "add_acc":
        context.user_data["waiting"] = "add_acc"
        await _safe_edit(
            q,
            "➕ Gõ username TikTok (nhiều dòng, mỗi dòng 1 user):",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("❌ Hủy", callback_data="cancel")]
            ]))

    elif data == "rm_acc":
        context.user_data["waiting"] = "rm_acc"
        await _safe_edit(
            q,
            "➖ Gõ username muốn xoá:",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("❌ Hủy", callback_data="cancel")]
            ]))

    elif data == "cancel":
        context.user_data["waiting"] = None
        text, kb = build_menu(w)
        await _safe_edit(q, text, reply_markup=kb)

    elif data == "shutdown":
        await _safe_edit(q, "🛑 đang tắt toàn bộ...")
        w.stop()
        context.bot_data["stop_evt"].set()


# ─── TEXT INPUT ────────────────────────────────────────────────────────────

async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    user = update.effective_user
    if chat is None or user is None:
        return
    if chat.id != CONFIG.allowed_chat_id or user.id != CONFIG.allowed_user_id:
        return
    if not update.message or not update.message.text:
        return
    text = update.message.text
    if text.startswith("/"):
        return
    waiting = context.user_data.get("waiting")
    if not waiting:
        return
    w: BoostWorker = context.bot_data["worker"]

    if waiting == "add_acc":
        added, skipped = [], []
        for line in text.splitlines():
            for tok in line.replace(",", " ").split():
                if STATE.add(tok):
                    added.append(normalize_username(tok))
                else:
                    skipped.append(tok)
        context.user_data["waiting"] = None
        lines = []
        if added:
            lines.append("➕ đã thêm: " + ", ".join(added))
        if skipped:
            lines.append("⏭ bỏ qua: " + ", ".join(skipped))
        await _safe_reply(update, "\n".join(lines) or "không đổi")

    elif waiting == "rm_acc":
        removed, miss = [], []
        for line in text.splitlines():
            for tok in line.replace(",", " ").split():
                if STATE.remove(tok):
                    removed.append(normalize_username(tok))
                else:
                    miss.append(tok)
        context.user_data["waiting"] = None
        lines = []
        if removed:
            lines.append("➖ đã xoá: " + ", ".join(removed))
        if miss:
            lines.append("❓ không có: " + ", ".join(miss))
        await _safe_reply(update, "\n".join(lines) or "không đổi")


# ─── SEND TO CHAT ──────────────────────────────────────────────────────────

async def send_to_chat(application: Application, text: str):
    try:
        await application.bot.send_message(chat_id=CONFIG.allowed_chat_id, text=text)
    except Exception as exc:
        log.error("gửi tele lỗi: %s", exc)


# ─── MAIN ──────────────────────────────────────────────────────────────────

async def run():
    loop = asyncio.get_running_loop()
    stop_evt = asyncio.Event()

    def _sig_handler(signum, frame):
        log.info("nhận signal %s — đang tắt", signum)
        try:
            loop.call_soon_threadsafe(stop_evt.set)
        except Exception:
            pass

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _sig_handler)
        except (ValueError, OSError):
            pass

    _init_state_file()

    application = Application.builder().token(CONFIG.bot_token).build()

    def on_result(results: List[str], manual: bool):
        if not results:
            return
        real = [r for r in results if "⏳" not in r]
        if not real and not manual:
            return
        text = (
            "📊 Chu kỳ buff xong lúc "
            + datetime.now().strftime("%H:%M:%S")
            + "\n"
            + "\n".join(results)
        )
        asyncio.run_coroutine_threadsafe(send_to_chat(application, text), loop)

    def on_notify(text: str):
        asyncio.run_coroutine_threadsafe(send_to_chat(application, text), loop)

    async def _send_doc(filename: str, data_bytes: bytes):
        try:
            await application.bot.send_document(
                chat_id=CONFIG.allowed_chat_id,
                document=io.BytesIO(data_bytes),
                filename=filename,
            )
        except Exception as exc:
            log.error("gửi document lỗi: %s", exc)

    def on_dump(username: str, raw_json: str):
        try:
            data_bytes = raw_json.encode("utf-8")
        except Exception:
            return
        if len(data_bytes) > 4 * 1024 * 1024:
            data_bytes = data_bytes[-2 * 1024 * 1024:]
        safe_name = username.lstrip("@").replace("/", "_")
        filename = f"fblog_{safe_name}_{int(time.time())}.json"
        asyncio.run_coroutine_threadsafe(_send_doc(filename, data_bytes), loop)

    STATE.load()
    worker = BoostWorker(CONFIG, on_result, on_notify, on_dump=on_dump)

    application.bot_data["worker"] = worker
    application.bot_data["stop_evt"] = stop_evt

    application.add_handler(CommandHandler("start", h_menu))
    application.add_handler(CommandHandler("menu", h_menu))
    application.add_handler(CommandHandler("status", h_menu))
    application.add_handler(CommandHandler("add", h_add))
    application.add_handler(CommandHandler("remove", h_remove))
    application.add_handler(CommandHandler("boost", h_boost))
    application.add_handler(CommandHandler("pause", h_pause))
    application.add_handler(CommandHandler("resume", h_resume))
    application.add_handler(CommandHandler("recreate", h_recreate))
    application.add_handler(CommandHandler("shutdown", h_shutdown))
    application.add_handler(CommandHandler("help", h_help))
    application.add_handler(CallbackQueryHandler(on_callback))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))

    worker.start()
    log.info("worker đã start, bot khởi động...")

    await application.initialize()
    await application.start()
    await application.updater.start_polling()
    log.info("bot đang poll.")

    try:
        await stop_evt.wait()
    finally:
        log.info("đang tắt...")
        worker.stop()
        await asyncio.to_thread(worker.join, 10)
        if worker.is_alive():
            log.warning("worker không thoát kịp — kill driver")
            kill_driver(worker._driver)
            cleanup_stuck_chrome()
            await asyncio.to_thread(worker.join, 5)
            if worker.is_alive():
                log.error("worker vẫn sống sau kill — bỏ qua")

        try:
            await asyncio.sleep(1.0)
        except Exception:
            pass

        shutdown_errors = []
        for name, coro in (
            ("updater", application.updater.stop()),
            ("app", application.stop()),
            ("shutdown", application.shutdown()),
        ):
            try:
                await coro
            except Exception as exc:
                shutdown_errors.append(f"{name}: {exc}")
                log.warning("stop %s lỗi: %s", name, exc)

        if shutdown_errors:
            log.warning("shutdown xong với %d lỗi: %s",
                        len(shutdown_errors), "; ".join(shutdown_errors))
        else:
            log.info("đã tắt sạch.")


if __name__ == "__main__":
    asyncio.run(run())
