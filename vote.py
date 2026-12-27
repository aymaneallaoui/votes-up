#!/usr/bin/env python3
"""Keep a candidate on top of mideltcom.com's شخصية السنة poll (Coolify-ready).

Runs as a long-lived guard service:
  * votes through a rotating proxy gateway (ProxyEmpire style) or a fixed proxy list
  * holds a lead over the runner-up, topping up when the gap shrinks
  * every day at DAILY_AT (default 00:00 Africa/Casablanca) rebuilds the daily margin
  * stops by itself (exit 0) when the site closes voting
  * touches DATA_DIR/heartbeat on every tick for Docker/Coolify healthchecks
"""
import argparse
import base64
import concurrent.futures as cf
import html as html_lib
import json
import os
from queue import Queue, Empty
import random
import re
import secrets
import signal
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

BASE = "https://mideltcom.com"
API = BASE + "/wp-json/mideltcom/v1/"
PAGE = BASE + "/shakhsiyat-assana/"

NAMES = {
    1: "الدكتور محمد مهيب", 2: "أسامة باريك", 3: "يوسف زيان", 4: "عبد الله علاوي",
    5: "ابتسام طارق", 6: "مروان شباعتو", 7: "رشيد عدنان", 8: "الدكتور حسن بوزيان",
    9: "هشام أبوطاهير", 10: "هشام كبيري", 11: "سعاد كورادا", 12: "أحمد الحمامي",
    13: "مصطفى اليوسفي", 14: "أسماء الكوهن",
}

UAS = [
    "Mozilla/5.0 (Linux; Android 14; SM-A546E) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13; Redmi Note 12) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/148E148 Safari/604.1",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64; rv:132.0) Gecko/20100101 Firefox/132.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Safari/605.1.15",
]

ROTATING_HOSTS = {"v2.proxyempire.io", "datacenter.proxyempire.io", "unlimited.proxyempire.io"}

# Glyph templates for the plugin 1.4.1 arithmetic captcha (two digits, 16x20 at 1x).
CAPTCHA_TEMPLATES = {
    "1": (
        "......####......",
        "......####......",
        "....######......",
        "....######......",
        "..########......",
        "..########......",
        "......####......",
        "......####......",
        "......####......",
        "......##........",
        "......####......",
        "......####......",
        "......####......",
        "......####......",
        "......####......",
        "......####......",
        "......####......",
        "......#.##......",
        "..######.#####..",
        "..#######.####..",
    ),
    "2": (
        "....########....",
        "....########....",
        "..####....####..",
        "..####....####..",
        "####........####",
        "####........####",
        "............####",
        "............####",
        "..........####..",
        "..........####..",
        "........####....",
        "........####....",
        "......####......",
        "......####......",
        "....####........",
        "....####........",
        "..####..........",
        "..####..........",
        "################",
        "################",
    ),
    "3": (
        "..##########....",
        "..##########....",
        "####......####..",
        "####......####..",
        "............####",
        "............####",
        "..........####..",
        "..........####..",
        "......######....",
        "......######....",
        "..........####..",
        "..........####..",
        "............####",
        "............####",
        "............####",
        "............####",
        "####......####..",
        "####......####..",
        "..##########....",
        "..##########....",
    ),
    "4": (
        "..........####..",
        "..........####..",
        "........######..",
        "........######..",
        "......########..",
        "......########..",
        "....####..####..",
        "....####..####..",
        "..####....####..",
        "..####....####..",
        "####......####..",
        "####......####..",
        "######.......###",
        "################",
        "..........####..",
        "..........####..",
        "..........####..",
        "..........####..",
        "..........####..",
        "..........####..",
    ),
    "5": (
        "##############..",
        "##############..",
        "####............",
        "####............",
        "####............",
        "####............",
        "####..######....",
        "####..######....",
        "######....####..",
        "######....####..",
        "............####",
        "............####",
        "............####",
        "............####",
        "####........####",
        "####........####",
        "..####....####..",
        "..####....####..",
        "....########....",
        "....########....",
    ),
    "6": (
        "....########....",
        "....########....",
        "..####....####..",
        "..####....####..",
        "####........##..",
        "####........##..",
        "####............",
        "####............",
        "####..######....",
        "####..######....",
        "######....####..",
        "######....####..",
        "####........####",
        "####........####",
        "####........####",
        "####........####",
        "..####....####..",
        "..####....####..",
        "....########....",
        "....########....",
    ),
    "7": (
        "################",
        "################",
        "............####",
        "............####",
        "............####",
        "............####",
        "..........####..",
        "..........####..",
        "........####....",
        "........####....",
        "......####......",
        "......####......",
        "....####........",
        "....####........",
        "..####..........",
        "..####..........",
        "####............",
        "####............",
        "####............",
        "####............",
    ),
    "8": (
        "....########....",
        "....########....",
        "..####....####..",
        "..####....####..",
        "####........####",
        "####........####",
        "..####....####..",
        "..####....####..",
        "....########....",
        "....########....",
        "..####....####..",
        "..####....####..",
        "####........####",
        "####........####",
        "####........####",
        "####........#.##",
        "..####....####..",
        "..####....####..",
        "....########....",
        "....########....",
    ),
    "9": (
        "....########....",
        "....########....",
        "..####....####..",
        "..####....####..",
        "####........####",
        "####........####",
        "####........####",
        "####........####",
        "..####....######",
        "..####....#####.",
        "....######..####",
        "....######..####",
        "............####",
        "............####",
        "..##........####",
        "..##........####",
        "..####....####..",
        "..####....####..",
        "....########....",
        "....########....",
    ),
}
CAPTCHA_DIGITS = {
    d: [[1 if c == "#" else 0 for c in row] for row in rows]
    for d, rows in CAPTCHA_TEMPLATES.items()
}

PROXY_SOURCES = [
    "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&proxy_format=ipport&format=text&timeout=10000",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/all/data.txt",
    "https://api.openproxylist.xyz/http.txt",
    "https://www.proxy-list.download/api/v1/get?type=http",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/http.txt",
    "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
]

CFG = {}
STOP_FLAG = False


def env_num(name, default, cast=int):
    v = os.environ.get(name)
    if v is None or v.strip() == "":
        return default
    try:
        return cast(float(v)) if cast is int else cast(v)
    except ValueError:
        return default


def parse_plan(value):
    plan = []
    for part in (value or "").split(","):
        part = part.strip()
        if ":" not in part:
            continue
        a, b = part.split(":", 1)
        try:
            cand, gap = int(a), int(b)
        except ValueError:
            continue
        if 1 <= cand <= 18 and gap > 0:
            plan.append((cand, gap))
    return plan


def load_cfg():
    here = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.environ.get("DATA_DIR") or os.path.join(here, "data")
    os.makedirs(data_dir, exist_ok=True)
    return {
        "here": here,
        "data_dir": data_dir,
        "target": env_num("TARGET", 4),
        "margin": env_num("MARGIN", 45),
        "low": env_num("LOW", 20),
        "poll_min": env_num("POLL_MIN", 30, float),
        "poll_max": env_num("POLL_MAX", 120, float),
        "daily_at": os.environ.get("DAILY_AT", "00:00"),
        "daily_margin": env_num("DAILY_MARGIN", 60),
        "other_chance": env_num("OTHER_CHANCE", 0.35, float),
        "dip_end": os.environ.get("DIP_END", "").strip(),
        "dip_hours": env_num("DIP_HOURS", 4, float),
        "dip_lead": env_num("DIP_LEAD", 10),
        "quiet_start": os.environ.get("QUIET_START", "02:00").strip(),
        "quiet_end": os.environ.get("QUIET_END", "10:00").strip(),
        "notify_webhook": (os.environ.get("NOTIFY_WEBHOOK") or "").strip(),
        "discord_webhook": (os.environ.get("DISCORD_WEBHOOK") or "").strip(),
        "telegram_bot_token": (os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip(),
        "telegram_chat_id": (os.environ.get("TELEGRAM_CHAT_ID") or "").strip(),
        "ntfy_topic": (os.environ.get("NTFY_TOPIC") or "").strip(),
        "ntfy_server": (os.environ.get("NTFY_SERVER") or "https://ntfy.sh").strip().rstrip("/"),
        "notify_cooldown": env_num("NOTIFY_COOLDOWN", 300, float),
        "plan_start": os.environ.get("PLAN_START", "").strip(),
        "plan_end": os.environ.get("PLAN_END", "").strip(),
        "boost_base": env_num("BOOST_BASE", 3),
        "boost_plan": parse_plan(os.environ.get("BOOST_PLAN", "")),
        "captcha_key": (os.environ.get("CAPTCHA_API_KEY") or "").strip(),
        "captcha_provider": (os.environ.get("CAPTCHA_PROVIDER") or "").strip().lower(),
        "captcha_workers": env_num("CAPTCHA_WORKERS", 3),
        "turnstile_action": os.environ.get("TURNSTILE_ACTION", "vote"),
        "recaptcha_action": os.environ.get("RECAPTCHA_ACTION", "vote"),
        "turnstile_sitekey": "",
        "recaptcha_sitekey": "",
        "tz": os.environ.get("APP_TZ") or os.environ.get("TZ") or "Africa/Casablanca",
        "proxy_urls": os.environ.get("PROXY_URLS") or os.environ.get("PROXY_URL") or "",
        "timeout": env_num("HTTP_TIMEOUT", 10, float),
        "closed_check": env_num("CLOSED_CHECK", 45, float),
        "need": env_num("NEED", 100000),
        "workers": env_num("WORKERS", 60),
    }


def path(name):
    return os.path.join(CFG["data_dir"], name)


def log(msg):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line, flush=True)
    try:
        with open(path("vote.log"), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def parse_hhmm(value):
    try:
        h, m = [int(x) for x in (value or "").split(":")]
        if 0 <= h < 24 and 0 <= m < 60:
            return h * 60 + m
    except Exception:
        pass
    return None


def in_quiet(now_local):
    qs = parse_hhmm(CFG.get("quiet_start", ""))
    qe = parse_hhmm(CFG.get("quiet_end", ""))
    if qs is None or qe is None or qs == qe:
        return False
    cur = now_local.hour * 60 + now_local.minute
    if qs < qe:
        return qs <= cur < qe
    return cur >= qs or cur < qe


def seconds_until_quiet_end(now_local):
    qe = parse_hhmm(CFG.get("quiet_end", ""))
    if qe is None:
        return 0
    cur = now_local.hour * 3600 + now_local.minute * 60 + now_local.second
    return (qe * 60 - cur) % 86400 or 86400


def plan_active(now_local):
    if not CFG.get("boost_plan") or not CFG.get("plan_start"):
        return False
    naive_now = now_local.replace(tzinfo=None)
    try:
        start = datetime.fromisoformat(CFG["plan_start"])
        if start.tzinfo is not None:
            start = start.astimezone(now_local.tzinfo).replace(tzinfo=None)
        if naive_now < start:
            return False
        if CFG.get("plan_end"):
            end = datetime.fromisoformat(CFG["plan_end"])
            if end.tzinfo is not None:
                end = end.astimezone(now_local.tzinfo).replace(tzinfo=None)
            if naive_now >= end:
                return False
        return True
    except ValueError:
        return False


def hour_factor(now_local):
    h = now_local.hour
    if 10 <= h < 12:
        return random.uniform(1.4, 2.0)
    if 12 <= h < 17:
        return random.uniform(0.9, 1.25)
    if 17 <= h < 23:
        return random.uniform(0.65, 0.95)
    return random.uniform(1.5, 2.1)


NOTIFY_LAST = {}


def notify(event, message, cooldown=None):
    now = time.time()
    if cooldown is None:
        cooldown = CFG.get("notify_cooldown", 300)
    if cooldown and now - NOTIFY_LAST.get(event, 0) < cooldown:
        return
    NOTIFY_LAST[event] = now
    targets = []
    if CFG.get("discord_webhook"):
        targets.append(("discord", CFG["discord_webhook"]))
    if CFG.get("notify_webhook"):
        targets.append(("webhook", CFG["notify_webhook"]))
    if CFG.get("telegram_bot_token") and CFG.get("telegram_chat_id"):
        targets.append(("telegram", CFG["telegram_bot_token"], CFG["telegram_chat_id"]))
    if CFG.get("ntfy_topic"):
        targets.append(("ntfy", CFG["ntfy_topic"]))
    if not targets:
        return
    body = "[votes-up] %s" % message

    def _send():
        for t in targets:
            try:
                if t[0] == "discord":
                    payload = json.dumps({"content": body, "username": "votes-up"}).encode()
                    req = urllib.request.Request(
                        t[1], data=payload, method="POST",
                        headers={"Content-Type": "application/json", "User-Agent": "votes-up"},
                    )
                    with opener().open(req, timeout=8) as r:
                        r.read()
                elif t[0] == "webhook":
                    payload = json.dumps({"text": body, "content": body, "message": body}).encode()
                    req = urllib.request.Request(
                        t[1], data=payload, method="POST",
                        headers={"Content-Type": "application/json", "User-Agent": "votes-up"},
                    )
                    with opener().open(req, timeout=8) as r:
                        r.read()
                elif t[0] == "telegram":
                    url = "https://api.telegram.org/bot%s/sendMessage" % t[1]
                    payload = json.dumps({
                        "chat_id": t[2], "text": body, "disable_web_page_preview": True,
                    }).encode()
                    req = urllib.request.Request(
                        url, data=payload, method="POST",
                        headers={"Content-Type": "application/json", "User-Agent": "votes-up"},
                    )
                    with opener().open(req, timeout=8) as r:
                        r.read()
                elif t[0] == "ntfy":
                    url = "%s/%s" % (CFG.get("ntfy_server", "https://ntfy.sh"), t[1])
                    req = urllib.request.Request(
                        url, data=body.encode("utf-8"), method="POST",
                        headers={"Title": "votes-up", "User-Agent": "votes-up"},
                    )
                    with opener().open(req, timeout=8) as r:
                        r.read()
            except Exception as e:
                log("notify %s failed: %s" % (t[0], e))

    threading.Thread(target=_send, daemon=True).start()


def beat():
    try:
        with open(path("heartbeat"), "w") as f:
            f.write(str(int(time.time())))
    except OSError:
        pass


def load_json(p, default):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return default


def save_json(p, obj):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def headers(extra=None):
    h = {
        "User-Agent": random.choice(UAS),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ar-MA,ar;q=0.9,fr;q=0.8,en;q=0.7",
        "Referer": PAGE,
        "Origin": BASE,
        "Connection": "close",
    }
    if extra:
        h.update(extra)
    return h


def opener(proxy=None):
    if proxy:
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": "http://" + proxy, "https": "http://" + proxy})
        )
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def api_get(api_path="results", proxy=None, timeout=None):
    req = urllib.request.Request(API + api_path, headers=headers())
    with opener(proxy).open(req, timeout=timeout or CFG["timeout"]) as r:
        return json.loads(r.read().decode("utf-8"))


def _decode_png(data):
    if data[:8] != b"\x89PNG\r\n\x1a\n":
        return None
    pos, chunks, w, h, ct = 8, [], 0, 0, 0
    while pos + 8 <= len(data):
        ln, typ = struct.unpack(">I4s", data[pos:pos + 8])
        pos += 8
        chunk = data[pos:pos + ln]
        pos += ln + 4
        if typ == b"IHDR":
            w, h, depth, ct, _, _, interlace = struct.unpack(">IIBBBBB", chunk)
            if depth != 8 or interlace:
                return None
        elif typ == b"IDAT":
            chunks.append(chunk)
    ch = {0: 1, 2: 3, 4: 2, 6: 4}.get(ct)
    if not ch or not w or not h:
        return None
    try:
        raw = zlib.decompress(b"".join(chunks))
    except zlib.error:
        return None
    stride = w * ch
    rows = []
    prev = bytearray(stride)
    p = 0
    for _ in range(h):
        ft = raw[p]
        p += 1
        line = bytearray(raw[p:p + stride])
        p += stride
        if ft == 1:
            for i in range(ch, stride):
                line[i] = (line[i] + line[i - ch]) & 255
        elif ft == 2:
            for i in range(stride):
                line[i] = (line[i] + prev[i]) & 255
        elif ft == 3:
            for i in range(stride):
                a = line[i - ch] if i >= ch else 0
                line[i] = (line[i] + ((a + prev[i]) >> 1)) & 255
        elif ft == 4:
            for i in range(stride):
                a = line[i - ch] if i >= ch else 0
                b = prev[i]
                c = prev[i - ch] if i >= ch else 0
                pp = a + b - c
                pa, pb, pc = abs(pp - a), abs(pp - b), abs(pp - c)
                line[i] = (line[i] + (a if (pa <= pb and pa <= pc) else (b if pb <= pc else c))) & 255
        rows.append(bytes(line))
        prev = line
    return w, h, ch, ct, rows


def _captcha_mask(png):
    dec = _decode_png(png)
    if not dec:
        return None
    w, h, ch, ct, rows = dec
    if w % 2 or h % 2:
        return None
    W, H = w // 2, h // 2
    mask = []
    for y in range(H):
        r0, r1 = rows[2 * y], rows[2 * y + 1]
        row = []
        for x in range(W):
            dark = 0
            for rb in (r0, r1):
                for i in (2 * x * ch, (2 * x + 1) * ch):
                    if ch == 1:
                        ink = rb[i] < 130
                    elif ch == 2:
                        ink = rb[i] < 130
                    else:
                        ink = rb[i] < 100 and rb[i + 1] < 100 and rb[i + 2] < 180
                    if ink:
                        dark += 1
            row.append(1 if dark >= 2 else 0)
        mask.append(row)
    return W, H, mask


def _captcha_glyph(mask, x0, x1, h=20):
    H = len(mask)
    if H < h or x1 > len(mask[0]):
        return None
    counts = [sum(row[x0:x1]) for row in mask]
    top = max(range(H - h + 1), key=lambda y: sum(counts[y:y + h]))
    return [mask[y][x0:x1] for y in range(top, top + h)]


def _digit_score(g, t):
    inter = union = 0
    for gy, ty in zip(g, t):
        for gp, tp in zip(gy, ty):
            if gp and tp:
                inter += 1
                union += 1
            elif gp or tp:
                union += 1
    return inter / union if union else 0.0


def _classify_digit(g):
    scores = sorted(((_digit_score(g, t), d) for d, t in CAPTCHA_DIGITS.items()),
                    key=lambda z: -z[0])
    if not scores or scores[0][0] < 0.7:
        return "", 0.0
    if len(scores) > 1 and scores[0][0] - scores[1][0] < 0.08:
        return "", 0.0
    return scores[0][1], scores[0][0]


def solve_captcha(img):
    """Decode a mideltcom arithmetic captcha PNG; return (answer, confidence)."""
    if not img:
        return "", 0.0
    if img.startswith("data:"):
        img = img.split(",", 1)[1]
    try:
        png = base64.b64decode(img)
    except Exception:
        return "", 0.0
    m = _captcha_mask(png)
    if not m:
        return "", 0.0
    W, H, mask = m
    if W != 142 or H != 44:
        return "", 0.0
    a = _captcha_glyph(mask, 8, 24)
    b = _captcha_glyph(mask, 80, 96)
    if not a or not b:
        return "", 0.0
    da, sa = _classify_digit(a)
    db, sb = _classify_digit(b)
    if not da or not db:
        return "", min(sa, sb)
    return str(int(da) + int(db)), min(sa, sb)


def fetch_captcha(proxy=None):
    req = urllib.request.Request(
        API + "captcha?_=%d" % int(time.time() * 1000), headers=headers()
    )
    with opener(proxy).open(req, timeout=CFG.get("timeout", 10)) as r:
        d = json.loads(r.read().decode("utf-8", "replace"))
    return d.get("token", ""), d.get("img", "")


DEFAULT_TURNSTILE_SITEKEY = "0x4AAAAAAG8k2UwSeIiMbiqV"
DEFAULT_RECAPTCHA_SITEKEY = "6Ld6v1AuAAAAAP7NZ7E6ZPUeYw4jMRuKsHEjfhba"


def fetch_sitekeys():
    ts, rc = "", ""
    try:
        req = urllib.request.Request(PAGE, headers=headers())
        with opener().open(req, timeout=15) as r:
            txt = html_lib.unescape(r.read().decode("utf-8", "replace"))
        m = re.search(r'"turnstile"\s*:\s*"([^"]+)"', txt)
        if m:
            ts = m.group(1)
        m = re.search(r'"recaptcha"\s*:\s*"([^"]+)"', txt)
        if m:
            rc = m.group(1)
    except Exception:
        pass
    return ts or DEFAULT_TURNSTILE_SITEKEY, rc or DEFAULT_RECAPTCHA_SITEKEY


def http_json(url, payload, timeout=25, form=False):
    if form:
        body = urllib.parse.urlencode(payload).encode()
        ctype = "application/x-www-form-urlencoded"
    else:
        body = json.dumps(payload).encode()
        ctype = "application/json"
    req = urllib.request.Request(
        url, data=body, headers={"Content-Type": ctype, "User-Agent": random.choice(UAS)}
    )
    with opener().open(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def _provider():
    key = CFG.get("captcha_key", "")
    return CFG.get("captcha_provider") or ("capsolver" if key.startswith("CAP-") else "2captcha")


def _capsolver_task(key, task, deadline):
    try:
        r = http_json("https://api.capsolver.com/createTask", {"clientKey": key, "task": task})
        if r.get("errorId"):
            log("capsolver createTask %s error: %s" % (task.get("type"), r.get("errorDescription")))
            return ""
        tid = r.get("taskId")
        while time.time() < deadline:
            time.sleep(2)
            s = http_json("https://api.capsolver.com/getTaskResult", {"clientKey": key, "taskId": tid})
            if s.get("status") == "ready":
                sol = s.get("solution") or {}
                if os.environ.get("CAPTCHA_DEBUG"):
                    log("capsolver solution %s keys=%s" % (task.get("type"), ",".join(sorted(sol.keys()))))
                return sol.get("token") or sol.get("gRecaptchaResponse") or sol.get("recaptchaResponse") or ""
            if s.get("errorId"):
                log("capsolver getTaskResult %s error: %s" % (task.get("type"), s.get("errorDescription")))
                return ""
    except Exception as e:
        log("capsolver exception (%s): %s" % (task.get("type"), e))
    return ""


def solve_turnstile(sitekey=None, action=None):
    key = CFG.get("captcha_key", "")
    if not key:
        return ""
    sitekey = sitekey or CFG.get("turnstile_sitekey") or DEFAULT_TURNSTILE_SITEKEY
    action = action or CFG.get("turnstile_action", "vote")
    deadline = time.time() + 120
    if _provider() == "capsolver":
        task = {
            "type": "AntiTurnstileTaskProxyLess",
            "websiteURL": PAGE,
            "websiteKey": sitekey,
            "metadata": {"action": action},
        }
        return _capsolver_task(key, task, deadline)
    try:
        r = http_json("https://2captcha.com/in.php", {
            "method": "turnstile", "key": key, "sitekey": sitekey,
            "pageurl": PAGE, "action": action, "json": 1,
        }, form=True)
        if str(r.get("status")) != "1":
            log("2captcha turnstile in.php error: %s" % r.get("request"))
            return ""
        rid = r.get("request")
        while time.time() < deadline:
            time.sleep(5)
            s = http_json("https://2captcha.com/res.php?key=%s&action=get&id=%s&json=1" % (key, rid), {})
            if str(s.get("status")) == "1":
                return s.get("request", "")
            if s.get("request") not in ("CAPCHA_NOT_READY",):
                log("2captcha turnstile res.php: %s" % s.get("request"))
                return ""
    except Exception as e:
        log("2captcha turnstile exception: %s" % e)
    return ""


def _capsolver_proxy(proxy):
    if not proxy:
        return ""
    p = proxy.strip()
    if "://" in p:
        p = p.split("://", 1)[1]
    if "@" in p:
        auth, host = p.rsplit("@", 1)
        if auth and ":" in host:
            return "http:%s:%s" % (host, auth)
    return "http:" + p


def solve_recaptcha(sitekey=None, action=None, task_type=None, proxy=None):
    key = CFG.get("captcha_key", "")
    if not key:
        return ""
    sitekey = sitekey or CFG.get("recaptcha_sitekey") or DEFAULT_RECAPTCHA_SITEKEY
    action = action or CFG.get("recaptcha_action", "vote")
    deadline = time.time() + 120
    if _provider() == "capsolver":
        if proxy:
            task_type = task_type or os.environ.get("RECAPTCHA_PROXY_TASK_TYPE") or "ReCaptchaV3Task"
        else:
            task_type = task_type or os.environ.get("RECAPTCHA_TASK_TYPE") or "ReCaptchaV3TaskProxyLess"
        task_type = task_type.strip()
        task = {
            "type": task_type,
            "websiteURL": PAGE,
            "websiteKey": sitekey,
            "pageAction": action,
        }
        if proxy:
            task["proxy"] = _capsolver_proxy(proxy)
        tok = _capsolver_task(key, task, deadline)
        if tok:
            return tok
        if task_type != "ReCaptchaV3TaskProxyLess":
            task["type"] = "ReCaptchaV3TaskProxyLess"
            task.pop("proxy", None)
            return _capsolver_task(key, task, deadline)
        return ""
    try:
        r = http_json("https://2captcha.com/in.php", {
            "method": "userrecaptcha", "key": key, "googlekey": sitekey,
            "pageurl": PAGE, "version": "v3", "action": action, "json": 1,
        }, form=True)
        if str(r.get("status")) != "1":
            log("2captcha recaptcha in.php error: %s" % r.get("request"))
            return ""
        rid = r.get("request")
        while time.time() < deadline:
            time.sleep(5)
            s = http_json("https://2captcha.com/res.php?key=%s&action=get&id=%s&json=1" % (key, rid), {})
            if str(s.get("status")) == "1":
                return s.get("request", "")
            if s.get("request") not in ("CAPCHA_NOT_READY",):
                log("2captcha recaptcha res.php: %s" % s.get("request"))
                return ""
    except Exception as e:
        log("2captcha recaptcha exception: %s" % e)
    return ""


def _proxy_parts(proxy):
    raw = (proxy or "").strip()
    if "://" not in raw:
        raw = "http://" + raw
    u = urllib.parse.urlsplit(raw)
    return u.hostname or "", u.port or 5000, urllib.parse.unquote(u.username or ""), urllib.parse.unquote(u.password or "")


def _browser_attempt(participant, proxy):
    from playwright.sync_api import sync_playwright
    host, port, user, pwd = _proxy_parts(proxy)
    if host and "proxyempire.io" in host and user:
        user = re.sub(r"-sid-[A-Za-z0-9]+", "", user)
        user = re.sub(r"-region-[A-Za-z0-9_-]+", "", user)
        countries = [c.strip().lower() for c in (os.environ.get("BROWSER_COUNTRIES") or "de,fr,gb").split(",") if c.strip()]
        if countries:
            user = re.sub(r"-country-[A-Za-z0-9]+", "", user) + "-country-" + random.choice(countries)
        user = user + "-sid-" + secrets.token_hex(5)
    launch_kwargs = {
        "headless": False,
        "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"],
        "timeout": 30000,
    }
    chrome_path = os.environ.get("CHROME_PATH")
    if chrome_path:
        launch_kwargs["executable_path"] = chrome_path
    if host:
        proxy_cfg = {"server": "http://%s:%d" % (host, port)}
        if user:
            proxy_cfg["username"] = user
        if pwd:
            proxy_cfg["password"] = pwd
        launch_kwargs["proxy"] = proxy_cfg
    with sync_playwright() as pw:
        browser = pw.chromium.launch(**launch_kwargs)
        try:
            ctx = browser.new_context(
                locale="ar-MA",
                timezone_id="Africa/Casablanca",
                viewport={"width": 412, "height": 915},
                is_mobile=True,
                has_touch=True,
                user_agent="Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Mobile Safari/537.36",
            )
            ctx.add_init_script("Object.defineProperty(navigator,'webdriver',{get:()=>false});")
            blocked_hosts = (
                "facebook.com", "fbcdn.net", "fbsbx.com", "youtube.com", "ytimg.com",
                "tiktok.com", "twitter.com", "twimg.com", "instagram.com", "doubleclick.net",
                "google-analytics.com", "googletagmanager.com", "onesignal.com", "googlesyndication.com",
            )

            def _route(route):
                req = route.request
                host = urllib.parse.urlsplit(req.url).hostname or ""
                rtype = req.resource_type
                if rtype in ("media", "font"):
                    return route.abort()
                if any(h in host for h in blocked_hosts):
                    return route.abort()
                if rtype == "image" and not any(h in host for h in ("cloudflare.com", "gstatic.com", "google.com")):
                    return route.abort()
                return route.continue_()

            ctx.route("**/*", _route)
            page = ctx.new_page()
            page.goto(PAGE, wait_until="domcontentloaded", timeout=12000)
            page.wait_for_function(
                "document.getElementById('mcv') && window.turnstile && window.grecaptcha", timeout=10000
            )
            page.wait_for_timeout(2000)
            clicked = page.evaluate(
                "(n)=>{const b=document.querySelector('.mcv-card[data-num=\"'+n+'\"] .mcv-btn'); if(b){b.click(); return true;} return false;}",
                participant,
            )
            if not clicked:
                raise RuntimeError("vote button not found")
            page.wait_for_timeout(2000)
            box = page.locator(".mcv-dialog .mcv-captcha").bounding_box()
            ts = ""
            for i in range(14):
                ts = page.evaluate(
                    "()=>{const i=document.querySelector('.mcv-dialog input[name=\"cf-turnstile-response\"]'); return i?i.value:'';}"
                )
                if ts:
                    break
                if box:
                    dx = box["width"] * (0.25 if i % 2 else 0.5)
                    page.mouse.click(box["x"] + dx, box["y"] + box["height"] / 2)
                page.wait_for_timeout(1300)
            if not ts:
                raise RuntimeError("turnstile timeout")
            rc = ""
            for _ in range(2):
                rc = page.evaluate(
                    "async()=>{const cfg=JSON.parse(document.getElementById('mcv').getAttribute('data-cfg'));"
                    "await new Promise(r=>{const w=()=>{if(window.grecaptcha&&window.grecaptcha.ready)r();else setTimeout(w,200);};w();});"
                    "return await new Promise((res,rej)=>{const t=setTimeout(()=>rej(new Error('rc timeout')),12000);"
                    "window.grecaptcha.ready(()=>{window.grecaptcha.execute(cfg.recaptcha,{action:'vote'}).then(k=>{clearTimeout(t);res(k);},e=>{clearTimeout(t);rej(e);});});});}"
                )
                if rc and len(rc) > 1000:
                    break
                page.wait_for_timeout(900)
            if not rc:
                raise RuntimeError("recaptcha empty")
            tok = secrets.token_hex(16)
            res = page.evaluate(
                "async({rc,ts,tok,part})=>{const body={participant:Number(part),token:tok,turnstile:ts,recaptcha:rc};"
                "const r=await fetch('https://mideltcom.com/wp-json/mideltcom/v1/vote',{method:'POST',credentials:'same-origin',cache:'no-store',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});"
                "let d={}; try{d=await r.json();}catch(e){} return {status:r.status,d:d};}",
                {"rc": rc, "ts": ts, "tok": tok, "part": participant},
            )
            return res.get("status", 0), res.get("d") or {}
        finally:
            try:
                browser.close()
            except Exception:
                pass


def browser_vote(participant, proxy, attempts=2):
    workers = max(1, min(8, int(os.environ.get("BROWSER_WORKERS", "3"))))
    last_code = ""

    def one(round_no, slot):
        t0 = time.time()
        try:
            code, d = _browser_attempt(participant, proxy)
        except Exception as e:
            msg = str(e).replace("\n", " | ")
            log("browser vote r%d/%d w%d failed: %s"
                % (round_no, attempts, slot, msg[-300:]))
            return "error", None
        dt = time.time() - t0
        code_s = (d or {}).get("code") if isinstance(d, dict) else ""
        if code == 200 and "counts" in d and "voted" in d and d.get("voted"):
            log("browser vote ok in %.1fs (participant=%d, r%d w%d)" % (dt, participant, round_no, slot))
            return "ok", d
        log("browser vote r%d/%d w%d: http=%s code=%s (%.1fs)"
            % (round_no, attempts, slot, code, code_s, dt))
        if code_s == "closed":
            return "closed", d
        if code_s == "ip_limit":
            return "ip_limit", d
        if code_s == "already_voted":
            return "already", d
        if code_s in ("bot", "captcha"):
            return code_s, d
        return "fail", d

    for rnd in range(1, attempts + 1):
        if rnd > 1:
            time.sleep(random.uniform(1.0, 2.0))
        beat()
        results = []
        with cf.ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(one, rnd, i + 1) for i in range(workers)]
            for f in cf.as_completed(futs):
                results.append(f.result())
        for status, d in results:
            if status == "ok":
                return "ok", d
            if status == "closed":
                return "closed", d
            if status == "ip_limit":
                return "ip_limit", d
            if status == "already":
                return "already", d
            if status in ("bot", "captcha"):
                last_code = status
    if last_code == "captcha":
        return "captcha", None
    if last_code == "bot":
        return "bot", None
    return "fail", None


def api_post_vote(participant, token, proxy=None, timeout=None, captcha_token="", captcha_answer="",
                  turnstile="", recaptcha=""):
    payload = {"participant": participant, "token": token}
    if turnstile:
        payload["turnstile"] = turnstile
    if recaptcha:
        payload["recaptcha"] = recaptcha
    if captcha_token:
        payload["captcha_token"] = captcha_token
        payload["captcha_answer"] = captcha_answer
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        API + "vote", data=data, method="POST",
        headers=headers({"Content-Type": "application/json"}),
    )
    try:
        with opener(proxy).open(req, timeout=timeout or CFG["timeout"]) as r:
            return r.status, json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode("utf-8"))
        except Exception:
            return e.code, {}


def parse_proxy_line(line):
    """Accept ip:port, ip:port:user:pass, user:pass@host:port, http://user:pass@host:port."""
    line = (line or "").strip()
    if not line or line.startswith("#"):
        return None
    if "://" in line:
        line = line.split("://", 1)[1]
    if "@" in line:
        return line
    parts = line.split(":")
    if len(parts) == 2:
        return line
    if len(parts) == 4:
        if parts[1].isdigit():
            return "%s:%s@%s:%s" % (parts[2], parts[3], parts[0], parts[1])
        return "%s:%s@%s:%s" % (parts[0], parts[1], parts[2], parts[3])
    return line


def is_rotating(proxy):
    if not proxy:
        return False
    host = proxy.rsplit("@", 1)[-1].split(":")[0].lower()
    return host in ROTATING_HOSTS or host.endswith(".rotating")


def read_proxy_file(p):
    out = []
    if os.path.exists(p):
        for line in open(p):
            x = parse_proxy_line(line)
            if x:
                out.append(x)
    return out


def load_proxies():
    out = []
    if CFG["proxy_urls"].strip():
        for chunk in re.split(r"[\n,;]+", CFG["proxy_urls"]):
            x = parse_proxy_line(chunk)
            if x:
                out.append(x)
    else:
        for p in (path("proxies.txt"), os.path.join(CFG["here"], "proxies.txt")):
            out.extend(read_proxy_file(p))
    seen = set()
    return [p for p in out if not (p in seen or seen.add(p))]


def load_backup_proxies():
    out = []
    for p in (path("proxies.free.txt"), os.path.join(CFG["here"], "proxies.free.txt")):
        out.extend(read_proxy_file(p))
    seen = set()
    return [p for p in out if not (p in seen or seen.add(p))][:60]


def check_proxy(proxy, timeout=6):
    try:
        d = api_get("results", proxy=proxy, timeout=timeout)
        if "counts" in d:
            return proxy
    except Exception:
        pass
    return None


def validate_pool(proxies, timeout=None, workers=None):
    if not proxies:
        return []
    workers = workers or min(len(proxies), max(1, CFG.get("workers", 60)))
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(check_proxy, p, timeout or CFG["timeout"]) for p in proxies]
        return [f.result() for f in cf.as_completed(futs) if f.result()]


def choose_other(counts, target, blocked=None):
    blocked_set = set(blocked) if isinstance(blocked, (set, list, tuple)) else {blocked}
    others = [p for p in NAMES if p != target and p not in blocked_set]
    maxc = max(counts.get(str(p), 0) for p in others) or 1
    weights = [max(1, maxc - counts.get(str(p), 0)) for p in others]
    return random.choices(others, weights=weights)[0]


def stop_requested():
    return STOP_FLAG or os.path.exists(path("STOP"))


def wait(seconds, check_closed=False):
    """Sleep in small chunks, refreshing the heartbeat and watching for close/stop."""
    end = time.time() + seconds
    next_check = time.time() + CFG["closed_check"]
    while time.time() < end:
        if stop_requested():
            return "stop"
        beat()
        time.sleep(min(2.0, max(0.0, end - time.time())))
        if check_closed and time.time() >= next_check:
            next_check = time.time() + CFG["closed_check"]
            try:
                d = api_get("results")
                if not d.get("open", True):
                    return "closed"
            except Exception:
                pass
    return "ok"


def ensure_display():
    if os.environ.get("DISPLAY"):
        return
    try:
        os.makedirs("/tmp/.X11-unix", exist_ok=True)
        os.chmod("/tmp/.X11-unix", 0o1777)
    except OSError:
        pass
    logpath = "/tmp/xvfb-votes.log"
    try:
        out = open(logpath, "wb")
        proc = subprocess.Popen(
            ["Xvfb", ":99", "-screen", "0", "1280x900x24", "-nolisten", "tcp"],
            stdout=out, stderr=subprocess.STDOUT,
        )
        time.sleep(1.5)
        if proc.poll() is not None:
            try:
                msg = open(logpath, "rb").read().decode("utf-8", "replace")
            except OSError:
                msg = ""
            print("xvfb failed: %s" % msg[:800], flush=True)
        os.environ["DISPLAY"] = ":99"
    except Exception as e:
        print("xvfb start error: %s" % e, flush=True)


def run():
    global CFG
    ensure_display()
    CFG = load_cfg()
    target = CFG["target"]
    os.path.exists(path("STOP")) and os.remove(path("STOP"))
    state = load_json(path("state.json"), {"target_votes": 0, "other_votes": 0, "last_daily": ""})
    if not state.get("last_daily"):
        state["last_daily"] = datetime.now(ZoneInfo(CFG["tz"])).date().isoformat()
        save_json(path("state.json"), state)
    used = load_json(path("used_proxies.json"), {})
    all_proxies = load_proxies()
    queue = [p for p in all_proxies if is_rotating(p)]
    fixed = [p for p in all_proxies if not is_rotating(p)]
    if fixed:
        queue.extend(validate_pool(fixed))
    log("service start: target=%d (%s) margin=%d low=%d poll=%g-%gs daily=%s@%s margin=%d proxies=%d alive=%d tz=%s"
        % (target, NAMES.get(target, "?"), CFG["margin"], CFG["low"], CFG["poll_min"], CFG["poll_max"],
           CFG["daily_at"], CFG["tz"], CFG["daily_margin"], len(load_proxies()), len(queue), CFG["tz"]))
    if not queue:
        log("WARNING: no working proxy configured (set PROXY_URLS or provide proxies.txt)")
        notify("no_proxy", "no proxies at startup, zero rizz — fix PROXY_URLS gang", cooldown=0)
    channels = [
        name for name, on in (
            ("discord", CFG["discord_webhook"]),
            ("webhook", CFG["notify_webhook"]),
            ("telegram", CFG["telegram_bot_token"] and CFG["telegram_chat_id"]),
            ("ntfy", CFG["ntfy_topic"]),
        ) if on
    ]
    log("notify channels: %s" % (", ".join(channels) or "none configured"))
    if CFG["boost_plan"]:
        log("boost plan: base=%s %s start=%s%s"
            % (NAMES.get(CFG["boost_base"], CFG["boost_base"]),
               ", ".join("%s:+%d" % (NAMES.get(c, c), g) for c, g in CFG["boost_plan"]),
               CFG["plan_start"] or "-", (" end=" + CFG["plan_end"]) if CFG["plan_end"] else ""))
    if CFG["captcha_key"]:
        CFG["turnstile_sitekey"], CFG["recaptcha_sitekey"] = fetch_sitekeys()
        log("captcha solver: provider=%s turnstile=%s recaptcha=%s"
            % (_provider(), CFG["turnstile_sitekey"], CFG["recaptcha_sitekey"]))
    else:
        log("WARNING: CAPTCHA_API_KEY not set — votes will fail while site requires captcha")
        notify("captcha_solve", "CAPTCHA_API_KEY missing — can't solve captcha, zero rizz", cooldown=0)
    notify("start", "votes-up is awake ☕ target=%d (%s), margin=%d, quiet=%s-%s, alerts=%s — we're so back"
           % (target, NAMES.get(target, "?"), CFG["margin"], CFG["quiet_start"], CFG["quiet_end"],
              ",".join(channels) or "none"), cooldown=0)
    snapshots = []
    cast_target = 0
    cast_other = 0
    consecutive_fail = 0
    backup_loaded = False

    def has_budget(p):
        if used.get(p, {}).get("_dead"):
            return False
        return is_rotating(p) or used.get(p, {}).get(str(target), 0) < 5

    def requeue(proxy):
        if proxy and has_budget(proxy):
            queue.append(proxy)

    def next_proxy():
        while queue:
            p = queue.pop(0)
            if has_budget(p):
                return p
        return None

    def do_vote(participant, proxy):
        if os.environ.get("BROWSER_VOTE", "1") != "0":
            return browser_vote(participant, proxy, attempts=int(os.environ.get("BROWSER_ATTEMPTS", "2")))
        token = secrets.token_hex(16)
        if CFG["captcha_key"]:
            ts_token = solve_turnstile(CFG["turnstile_sitekey"], CFG["turnstile_action"])
            rc_token = solve_recaptcha(CFG["recaptcha_sitekey"], CFG["recaptcha_action"])
        else:
            ts_token, rc_token = "", ""
        if not ts_token or not rc_token:
            log("captcha solve failed (turnstile=%s recaptcha=%s)"
                % ("ok" if ts_token else "FAIL", "ok" if rc_token else "FAIL"))
            notify("captcha_solve", "captcha solve failed (turnstile=%s recaptcha=%s) — rerolling"
                   % ("ok" if ts_token else "FAIL", "ok" if rc_token else "FAIL"))
            return "captcha_solve", None
        try:
            code, d = api_post_vote(participant, token, proxy=proxy,
                                    turnstile=ts_token, recaptcha=rc_token)
        except Exception:
            if proxy:
                used.setdefault(proxy, {}).setdefault("_err", 0)
                used[proxy]["_err"] += 1
                if used[proxy]["_err"] >= 6 and not is_rotating(proxy):
                    return "dead", None
            return "net", None
        if code == 200 and "counts" in d and "voted" in d and d.get("voted"):
            return "ok", d
        code_s = d.get("code") if isinstance(d, dict) else ""
        if code_s == "already_voted":
            return "already", d
        if code_s == "captcha":
            log("captcha rejected: turnstile check failed")
            notify("captcha_reject", "site ratio'd our Turnstile token — token dead", cooldown=300)
            return "captcha", d
        if code_s == "bot":
            log("vote rejected: bot check failed (recaptcha v3 rejected our token)")
            notify("captcha_reject", "reCAPTCHA v3 rejected our token — site says bot, we're cooked", cooldown=300)
            return "bot", d
        if code_s == "ip_limit":
            return "ip_limit", d
        if code_s == "closed":
            return "closed", d
        log("vote rejected: http=%s code=%s body=%s" % (code, code_s, str(d)[:180]))
        return "fail", None

    def vote_with(participant, proxy):
        status, d = do_vote(participant, proxy)
        if proxy:
            if status == "ok":
                used.setdefault(proxy, {})["_err"] = 0
                used[proxy][str(participant)] = used.get(proxy, {}).get(str(participant), 0) + 1
            elif status == "ip_limit":
                used.setdefault(proxy, {})[str(participant)] = 5
            elif status == "dead":
                used.setdefault(proxy, {})["_dead"] = True
        save_json(path("used_proxies.json"), used)
        return status, d

    def finish_closed():
        state["closed"] = True
        state["closed_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        save_json(path("state.json"), state)
        if os.environ.get("CLOSED_MODE", "idle").strip().lower() == "exit":
            log("voting is closed — service finished (exit 0)")
            notify("closed", "poll closed — gg, we're out (exit 0), touch grass", cooldown=0)
            return 0
        log("voting is closed — voting stopped, idle keep-alive (CLOSED_MODE=idle)")
        notify("closed", "poll closed — gg, voting stopped, chilling keep-alive", cooldown=0)
        last_check = 0.0
        while True:
            beat()
            if stop_requested():
                log("stop requested")
                return 0
            now = time.time()
            if now - last_check >= 10:
                last_check = now
                try:
                    d = api_get("results", timeout=8)
                    if d.get("open"):
                        state["closed"] = False
                        save_json(path("state.json"), state)
                        log("voting reopened — resuming voter")
                        notify("reopen", "poll reopened — we're so back", cooldown=0)
                        os.execv(sys.executable, [sys.executable, os.path.abspath(sys.argv[0])] + sys.argv[1:])
                except Exception:
                    pass
            time.sleep(5)

    last_mtime = os.path.getmtime(path("proxies.txt")) if os.path.exists(path("proxies.txt")) else 0
    quiet_active = False
    dip_active = False
    gap_low = False
    site_down = False
    plan_sig = "%d|%s" % (CFG["boost_base"], ",".join("%d:%d" % p for p in CFG["boost_plan"]))
    plan_done = bool(CFG["boost_plan"]) and state.get("plan_done") == plan_sig
    plan_announced = False
    while True:
        if stop_requested():
            log("stop requested")
            notify("stop", "stop requested — logging off", cooldown=0)
            return 0
        beat()
        tz = ZoneInfo(CFG["tz"])
        now_local = datetime.now(tz)
        today = now_local.date().isoformat()
        try:
            dh, dm = [int(x) for x in CFG["daily_at"].split(":")]
        except Exception:
            dh, dm = 0, 0

        if in_quiet(now_local):
            if not quiet_active:
                quiet_active = True
                msg = "quiet hours %s-%s: brainrot hours — clocking out til %s 😴" % (
                    CFG["quiet_start"], CFG["quiet_end"], CFG["quiet_end"])
                log(msg)
                notify("quiet", msg, cooldown=0)
            sl = min(300.0, max(1.0, seconds_until_quiet_end(now_local)))
            w = wait(sl, check_closed=True)
            if w == "closed":
                return finish_closed()
            if w == "stop":
                log("stop requested")
                notify("stop", "stop requested — logging off", cooldown=0)
                return 0
            continue
        if quiet_active:
            quiet_active = False
            log("quiet hours over — resuming voting")
            notify("quiet", "quiet hours over — morning gang, we're voting again", cooldown=0)

        try:
            d = api_get("results")
            if site_down:
                site_down = False
                log("site reachable again")
                notify("site_up", "site is back — we're so back", cooldown=0)
        except Exception as e:
            log("site unreachable: %s — retrying" % e)
            if not site_down:
                site_down = True
            notify("site_down", "site ate a fat L: %s — retrying" % e, cooldown=180)
            if wait(10) == "stop":
                notify("stop", "stop requested — logging off", cooldown=0)
                return 0
            continue
        if not d.get("open", True):
            return finish_closed()
        counts = d.get("counts", {})
        cur = counts.get(str(target), 0)
        top_other = max(v for k, v in counts.items() if int(k) != target)
        gap = cur - top_other
        now = time.time()
        snapshots.append((now, top_other))
        snapshots[:] = [s for s in snapshots if now - s[0] <= 180] or snapshots[-1:]
        if len(snapshots) >= 2 and snapshots[-1][0] - snapshots[0][0] >= 5:
            dt = snapshots[-1][0] - snapshots[0][0]
            rival_rate = max(0.005, (snapshots[-1][1] - snapshots[0][1]) / dt)
            recent = [s for s in snapshots if now - s[0] <= 60]
            if len(recent) >= 2 and recent[-1][0] - recent[0][0] >= 5:
                rival_rate = max(rival_rate, (recent[-1][1] - recent[0][1]) / (recent[-1][0] - recent[0][0]))
        else:
            rival_rate = 0.05

        daily_due = state.get("last_daily") != today and (now_local.hour, now_local.minute) >= (dh, dm)
        want_margin = CFG["daily_margin"] if daily_due else CFG["margin"]

        # realism dip window: before DIP_END (e.g. midnight of the 27th) let the runner-up lead
        dip = False
        if CFG["dip_end"]:
            try:
                dip_end = datetime.fromisoformat(CFG["dip_end"])
                if dip_end.tzinfo is not None:
                    dip_end = dip_end.astimezone(tz).replace(tzinfo=None)
                dip_start = dip_end - timedelta(hours=CFG["dip_hours"])
                naive_now = now_local.replace(tzinfo=None)
                dip = dip_start <= naive_now < dip_end
            except ValueError:
                pass

        if dip:
            cand = max((int(k) for k in counts if int(k) != target),
                       key=lambda k: counts.get(str(k), 0))
            cand_votes = counts.get(str(cand), 0)
            lead = cand_votes - cur  # positive when the rival is ahead of our target
            want = CFG["dip_lead"]
            if not dip_active:
                dip_active = True
                msg = ("dip window: giving %s the aux cord to mog %s (lead %+d, want +%d) — for the plot"
                       % (NAMES.get(cand, cand), NAMES.get(target, target), lead, want))
                log(msg)
                notify("dip", msg, cooldown=0)
            if lead >= want:
                sl = min(CFG["poll_max"], max(CFG["poll_min"], random.uniform(60, 150)))
                log("dip window: %s leads %s by %d — watching %.0fs"
                    % (NAMES.get(cand, cand), NAMES.get(target, target), lead, sl))
                w = wait(sl, check_closed=True)
                if w == "closed":
                    return finish_closed()
                if w == "stop":
                    log("stop requested")
                    notify("stop", "stop requested — logging off", cooldown=0)
                    return 0
                continue
            sleep_after = random.uniform(10, 26) * hour_factor(now_local)
            if lead % 10 == 0 or lead > want - 3:
                log("dip window: pushing %s over %s (rival lead %+d, want +%d)"
                    % (NAMES.get(cand, cand), NAMES.get(target, target), lead, want))
        else:
            if dip_active:
                dip_active = False
                msg = "dip over — time to mog %s back, no cap" % NAMES.get(target, target)
                log(msg)
                notify("dip", msg, cooldown=0)
            cand = target
            boost_cand = None
            if CFG["boost_plan"] and not plan_done and plan_active(now_local):
                base_count = counts.get(str(CFG["boost_base"]), 0)
                deficits = []
                for pc, pg in CFG["boost_plan"]:
                    floor = base_count + pg
                    have = counts.get(str(pc), 0)
                    if have < floor:
                        deficits.append((floor - have, pc, floor))
                if deficits:
                    if not plan_announced:
                        plan_announced = True
                        parts = ["%s to %d" % (NAMES.get(pc, pc), base_count + pg)
                                 for pc, pg in CFG["boost_plan"]]
                        msg = ("rank reset unlocked: boosting %s — %s is cooked, ratio bozo, lock in"
                               % (", ".join(parts), NAMES.get(CFG["boost_base"], CFG["boost_base"])))
                        log(msg)
                        notify("plan_start", msg, cooldown=0)
                    deficits.sort(reverse=True)
                    boost_cand = deficits[0][1]
                else:
                    plan_done = True
                    state["plan_done"] = plan_sig
                    save_json(path("state.json"), state)
                    order = sorted(((counts.get(str(k), 0), int(k)) for k in counts),
                                   reverse=True)[:4]
                    top_txt = ", ".join("#%d %s %d" % (i + 1, NAMES.get(k, k), v)
                                        for i, (v, k) in enumerate(order))
                    msg = ("rank mogged: %s — %s got ratio'd bozo, W 💀"
                           % (top_txt, NAMES.get(CFG["boost_base"], CFG["boost_base"])))
                    log(msg)
                    notify("plan_done", msg, cooldown=0)
            if boost_cand is not None:
                if gap >= want_margin and daily_due:
                    state["last_daily"] = today
                    save_json(path("state.json"), state)
                    log("daily %s check: ahead by %d (target=%d, best other=%d) — OK"
                        % (today, gap, cur, top_other))
                    notify("daily_ok", "daily check: ahead by %d — W, no cap" % gap, cooldown=0)
                if gap >= want_margin and gap_low:
                    gap_low = False
                    notify("gap", "we're back on top by %d (target=%d, best other=%d) — ratio secured, bozo"
                           % (gap, cur, top_other), cooldown=0)
                if gap < want_margin:
                    cand = target
                    if gap < 0:
                        if not gap_low:
                            gap_low = True
                            notify("gap", "🚨 %s just lost #1, gap %d (best other %d) — catching up rn"
                                   % (NAMES.get(target, target), gap, top_other), cooldown=0)
                        sleep_after = random.uniform(6, 12)
                    else:
                        sleep_after = random.uniform(8, 18) * min(hour_factor(now_local), 1.6)
                    log("rank plan guard: gap %d < %d — keeping %s on top"
                        % (gap, want_margin, NAMES.get(target, target)))
                else:
                    cand = boost_cand
                    sleep_after = random.uniform(9, 22) * hour_factor(now_local)
            elif gap >= want_margin:
                if daily_due:
                    state["last_daily"] = today
                    save_json(path("state.json"), state)
                    log("daily %s check: ahead by %d (target=%d, best other=%d) — OK"
                        % (today, gap, cur, top_other))
                    notify("daily_ok", "daily check: ahead by %d — W, no cap" % gap, cooldown=0)
                if gap_low:
                    gap_low = False
                    notify("gap", "back ahead by %d (target=%d, best other=%d) — ratio secured, bozo"
                           % (gap, cur, top_other), cooldown=0)
                safe = (gap - CFG["low"]) / max(rival_rate, 0.01) * 0.35
                sl = min(CFG["poll_max"], max(CFG["poll_min"], safe)) * random.uniform(0.8, 1.2)
                nxt = now_local.replace(hour=dh, minute=dm, second=0, microsecond=0)
                if nxt <= now_local:
                    nxt += timedelta(days=1)
                until_next = (nxt - now_local).total_seconds()
                if 0 < until_next < sl + 5:
                    sl = max(1.0, until_next) + 1
                log("ahead by %d (target=%d, best other=%d, rival %+.1f/min) — watching %.0fs"
                    % (gap, cur, top_other, rival_rate * 60, sl))
                w = wait(sl, check_closed=True)
                if w == "closed":
                    return finish_closed()
                if w == "stop":
                    log("stop requested")
                    notify("stop", "stop requested — logging off", cooldown=0)
                    return 0
                continue
            else:
                if daily_due:
                    notify("daily_topup", "daily %s check: ahead by %d — locking in toward +%d, no cap"
                           % (today, gap, CFG["daily_margin"]), cooldown=600)

                # top-up needed; slower organic trickle with daytime pacing
                if gap < CFG["low"]:
                    if not gap_low:
                        gap_low = True
                        notify("gap", "gap dropped to %d (target=%d, best other=%d) — target getting ratio'd, boosting rn"
                               % (gap, cur, top_other), cooldown=0)
                    sleep_after = random.uniform(8, 18) * min(hour_factor(now_local), 1.6)
                    log("gap only %d (target=%d, best other=%d) — topping up" % (gap, cur, top_other))
                else:
                    sleep_after = random.uniform(15, 35) * hour_factor(now_local)

        if gap >= 0 and random.random() < 0.05:
            extra = random.uniform(45, 150)
            sleep_after += extra
            log("taking a short realistic break (%.0fs)" % extra)

        # hot-reload proxies.txt / proxies.free.txt changes (not used in env mode)
        try:
            pfile = path("proxies.txt")
            if os.path.exists(pfile):
                mt = os.path.getmtime(pfile)
                if mt > last_mtime:
                    last_mtime = mt
                    fresh = [p for p in read_proxy_file(pfile) if p not in queue and has_budget(p)]
                    if fresh:
                        alive = set(validate_pool(fresh))
                        queue.extend([p for p in fresh if p in alive])
                        log("proxies.txt changed — added %d alive" % len(alive))
        except OSError:
            pass

        proxy = next_proxy()
        if proxy is None:
            fresh = [p for p in load_proxies() if p not in queue and has_budget(p)]
            if fresh:
                alive = set(validate_pool(fresh))
                for p in fresh:
                    if p not in alive:
                        used.setdefault(p, {})["_dead"] = True
                save_json(path("used_proxies.json"), used)
                queue.extend([p for p in fresh if p in alive])
                proxy = next_proxy()
        if proxy is None:
            log("no usable proxy — waiting for one to appear")
            notify("no_proxy", "proxy pool dry, no proxies no rizz — waiting for one to appear", cooldown=600)
            if wait(15) == "stop":
                notify("stop", "stop requested — logging off", cooldown=0)
                return 0
            if os.path.exists(path("STOP")):
                return 0
            continue

        status, d2 = vote_with(cand, proxy)
        if status == "ok":
            counts = d2.get("counts", counts)
            prev_fail = consecutive_fail
            consecutive_fail = 0
            backup_loaded = False
            requeue(proxy)
            if prev_fail:
                notify("vote_recovered", "we're so back — voting recovered after %d Ls" % prev_fail,
                       cooldown=0)
            if cand == target:
                cast_target += 1
                state["target_votes"] = state.get("target_votes", 0) + 1
                log("vote #%d for %s: %d votes (best other %d)"
                    % (cast_target, NAMES.get(target, target), counts.get(str(target), 0),
                       max(v for k, v in counts.items() if int(k) != target)))
            else:
                if dip:
                    state["dip_votes"] = state.get("dip_votes", 0) + 1
                    cv = counts.get(str(cand), 0)
                    tv = counts.get(str(target), 0)
                    log("dip vote #%d for %s: %d votes (target %d, rival lead %+d)"
                        % (state["dip_votes"], NAMES.get(cand, cand), cv, tv, cv - tv))
                    # natural trickle for our candidate even while dipping
                    if random.random() < 0.12:
                        s3, d3 = vote_with(target, proxy)
                        if s3 == "ok":
                            counts = d3.get("counts", counts)
                            log("  + organic vote for %s" % NAMES.get(target, target))
                else:
                    state["boost_votes"] = state.get("boost_votes", 0) + 1
                    cv = counts.get(str(cand), 0)
                    tv = counts.get(str(target), 0)
                    log("boost vote #%d for %s: %d votes (target %d, %s %d)"
                        % (state["boost_votes"], NAMES.get(cand, cand), cv, tv,
                           NAMES.get(CFG["boost_base"], CFG["boost_base"]),
                           counts.get(str(CFG["boost_base"]), 0)))
            cur_t = counts.get(str(target), 0)
            best_t = max(v for k, v in counts.items() if int(k) != target)
            chance = CFG["other_chance"] * (1.0 if cur_t >= best_t else 0.2)
            if random.random() < chance:
                rival = max((int(k) for k in counts if int(k) != target),
                            key=lambda k: counts.get(str(k), 0))
                blocked = (target, cand) if cand != target else rival
                other = choose_other(counts, target, blocked=blocked)
                s2, _ = vote_with(other, proxy)
                if s2 == "ok":
                    cast_other += 1
                    state["other_votes"] = state.get("other_votes", 0) + 1
                    log("  + secondary vote for %s" % NAMES.get(other, other))
            save_json(path("state.json"), state)
        elif status == "ip_limit":
            requeue(proxy)
            continue
        elif status == "closed":
            return finish_closed()
        else:
            requeue(proxy)
            consecutive_fail += 1
            log("vote attempt failed (%s)%s" % (status, " via proxy" if proxy else ""))
            if status in ("bot", "captcha"):
                sleep_after = max(sleep_after, random.uniform(6, 12))
            if consecutive_fail >= 3:
                notify("vote_fail", "%d Ls in a row (last: %s) — this is so cooked, investigating"
                       % (consecutive_fail, status), cooldown=180)
            if consecutive_fail >= 5 and not backup_loaded:
                backup_loaded = True
                fb = [p for p in load_backup_proxies() if p not in queue and has_budget(p)]
                if fb:
                    alive = set(validate_pool(fb, timeout=5))
                    log("primary failing — backup proxies alive: %d/%d" % (len(alive), len(fb)))
                    notify("backup", "primary proxies cooked — called in %d/%d backup goons"
                           % (len(alive), len(fb)), cooldown=0)
                    queue.extend([p for p in fb if p in alive])
            if consecutive_fail >= 10:
                consecutive_fail = 0
                alive = set(validate_pool(list(queue)))
                for p in list(queue):
                    if p not in alive and not is_rotating(p):
                        used.setdefault(p, {})["_dead"] = True
                save_json(path("used_proxies.json"), used)
                queue[:] = [p for p in queue if p in alive or is_rotating(p)]
                log("revalidated queue: %d alive" % len(queue))
                notify("revalidate", "proxy audit: %d still valid, the rest got ratio'd" % len(queue), cooldown=60)

        w = wait(sleep_after)
        if w == "stop":
            log("stop requested")
            notify("stop", "stop requested — logging off", cooldown=0)
            return 0


def collect_limit(workers=80, timeout=7, limit=1500):
    CFG.update(load_cfg())
    cands = set()
    for url in PROXY_SOURCES:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": random.choice(UAS)})
            with urllib.request.urlopen(req, timeout=15) as r:
                txt = r.read().decode("utf-8", "replace")
        except Exception:
            continue
        for line in txt.splitlines():
            x = parse_proxy_line(line)
            if x:
                cands.add(x)
    log("candidates: %d" % len(cands))
    random.shuffle(list(cands))
    todo = list(cands)[:limit]
    alive = validate_pool(todo, timeout=timeout, workers=workers)
    out = path("proxies.txt")
    existing = set(read_proxy_file(out))
    with open(out, "a") as f:
        for p in alive:
            if p not in existing:
                f.write(p + "\n")
    log("collect: %d/%d alive -> %s" % (len(alive), len(todo), out))


def cmd_status():
    global CFG
    CFG = load_cfg()
    d = api_get("results")
    counts = d.get("counts", {})
    total = d.get("total", 0)
    hb = path("heartbeat")
    hb_age = int(time.time() - os.path.getmtime(hb)) if os.path.exists(hb) else None
    st = load_json(path("state.json"), {})
    print("open=%s total=%s heartbeat_age=%ss closed=%s last_daily=%s"
          % (d.get("open"), total, hb_age, st.get("closed"), st.get("last_daily")))
    for i, (p, c) in enumerate(sorted(counts.items(), key=lambda kv: (-kv[1], int(kv[0]))), 1):
        pct = round(100.0 * c / total, 1) if total else 0
        print("%2d. %-24s %5d  %4.1f%%%s" % (i, NAMES.get(int(p), p), c, pct,
              "  <-- TARGET" if int(p) == CFG["target"] else ""))


def cmd_stop():
    global CFG
    CFG = load_cfg()
    with open(path("STOP"), "w") as f:
        f.write("stop")
    print("stop requested")


def cmd_health():
    global CFG
    CFG = load_cfg()
    hb = path("heartbeat")
    if not os.path.exists(hb):
        print("no heartbeat")
        return 1
    age = time.time() - os.path.getmtime(hb)
    print("heartbeat age %.0fs" % age)
    try:
        with open(path("vote.log"), encoding="utf-8") as f:
            tail = [x.strip() for x in f.readlines()[-4:]]
        print("log: " + " | ".join(tail))
    except OSError as e:
        print("log: unreadable %s" % e)
    return 0 if age < 300 else 1


def main():
    global STOP_FLAG
    ap = argparse.ArgumentParser(description="mideltcom poll guard service")
    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("run", help="run the guard service (default)")
    sub.add_parser("status", help="show live standings and heartbeat")
    sub.add_parser("stop", help="write STOP flag and let the service exit")
    sub.add_parser("health", help="healthcheck: exit 0 if heartbeat < 300s")
    sc = sub.add_parser("collect", help="fetch free backup proxies into DATA_DIR/proxies.txt")
    sc.add_argument("--workers", type=int, default=80)
    sc.add_argument("--timeout", type=float, default=7)
    sc.add_argument("--limit", type=int, default=1500)
    args = ap.parse_args()

    def on_signal(*_):
        global STOP_FLAG
        STOP_FLAG = True
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    cmd = args.cmd or "run"
    if cmd == "run":
        sys.exit(run() or 0)
    elif cmd == "status":
        cmd_status()
    elif cmd == "stop":
        cmd_stop()
    elif cmd == "health":
        sys.exit(cmd_health())
    elif cmd == "collect":
        collect_limit(args.workers, args.timeout, args.limit)


if __name__ == "__main__":
    main()
