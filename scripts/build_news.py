#!/usr/bin/env python3
"""CCL 정적 뉴스 스냅샷 빌더 — data/news.json 생성.

ccl-miniapp/app.py 의 수집·번역·분류·발췌 요약·중복 병합 로직을 그대로 가져와
GitHub Actions(또는 로컬)에서 실행하는 독립 스크립트다. Flask 의존 없음.

- 11개 소스(거래소 공지 3 · 주요 피드 7 · 초고속 속보 1)를 병렬 수집
- Google gtx(비공식) 번역 → 실패 시 MyMemory 폴백 → 그래도 실패 시 원문 유지
- 키워드 점수제 호재/악재 추정(±2 강 / ±1 약, net ≥ ±2), 원문 발췌 요약(160~220자)
- URL 정규화 + 제목 토큰 Jaccard ≥ 0.6 중복 병합(관련 N건)
- 가짜/데모 뉴스 0건. 실패한 소스는 sources_status에 정직하게 노출.
- 출력: <repo>/data/news.json (60건 이하 · 190KB 이하)

사용법: python3 scripts/build_news.py [--out data/news.json] [--force]
"""
import concurrent.futures
import datetime
import hashlib
import html
import json
import os
import re
import sqlite3
import time
import urllib.parse

import xml.etree.ElementTree as ET
from html.parser import HTMLParser

import requests


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.environ.get("CCL_CACHE_DIR") or os.path.join(REPO_ROOT, ".cache")
DB_PATH = os.path.join(DATA_DIR, "ccl_news.sqlite")
KST = datetime.timezone(datetime.timedelta(hours=9))
UTC = datetime.timezone.utc

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
BASE_HEADERS = {
    "User-Agent": UA,
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
}

MAX_ITEMS = 60
MAX_BYTES = 190_000          # 192KB 한도 안전 마진
NEWS_MAX_AGE_SEC = 48 * 3600  # 일반 뉴스 48시간
NOTICE_MAX_AGE_SEC = 14 * 86400  # 거래소 공지 14일
SNAPSHOT_FRESH_SEC = 20
SOURCE_GUARD_SEC = float(os.environ.get("CCL_SOURCE_GUARD_SEC") or 9.0)   # 소스 수집 전체 가드
TOTAL_BUDGET_SEC = float(os.environ.get("CCL_TOTAL_BUDGET_SEC") or 90.0)  # 번역 포함 전체 예산 (정적 빌드 스크립트)
GTX_TIMEOUT = float(os.environ.get("CCL_GTX_TIMEOUT") or 9.0)
MYMEMORY_TIMEOUT = float(os.environ.get("CCL_MYMEMORY_TIMEOUT") or 8.0)
MYMEMORY_MAX_CALLS = int(os.environ.get("CCL_MYMEMORY_MAX_CALLS") or 10)   # 익명 5,000자/일 한도 보호

# ---------------------------------------------------------------------------
# 소스 정의 (Tier 0 거래소 공지 / Tier 1 글로벌·국내 피드 / Tier 2 초고속 속보)
# ---------------------------------------------------------------------------
SOURCES = [
    {"key": "coinness", "name": "Coinness 속보", "tier": 2, "group": "kr", "lang": "ko", "ttl": 60, "flash": True},
    {"key": "cmc", "name": "CoinMarketCap", "tier": 1, "group": "global", "lang": "en", "ttl": 120},
    {"key": "blockmedia", "name": "블록미디어", "tier": 1, "group": "kr", "lang": "ko", "ttl": 120},
    {"key": "coinspeaker", "name": "CoinSpeaker", "tier": 1, "group": "global", "lang": "en", "ttl": 240},
    {"key": "utoday", "name": "U.Today", "tier": 1, "group": "global", "lang": "en", "ttl": 240},
    {"key": "bitcoincom", "name": "Bitcoin.com", "tier": 1, "group": "global", "lang": "en", "ttl": 240},
    {"key": "gnews_en", "name": "Google News EN", "tier": 1, "group": "global", "lang": "en", "ttl": 300},
    {"key": "gnews_kr", "name": "Google News KR", "tier": 1, "group": "kr", "lang": "ko", "ttl": 300},
    {"key": "bithumb", "name": "빗썸 공지", "tier": 0, "group": "notice", "lang": "ko", "ttl": 300},
    {"key": "binance", "name": "바이낸스 공지", "tier": 0, "group": "notice", "lang": "en", "ttl": 300},
    {"key": "okx", "name": "OKX 공지", "tier": 0, "group": "notice", "lang": "en", "ttl": 300},
]
SOURCE_BY_KEY = {s["key"]: s for s in SOURCES}

# 시드 상위 6개(기본 워치리스트) + 확장 후보
COIN_META = [
    {"s": "BTC", "n": "비트코인", "d": True},
    {"s": "ETH", "n": "이더리움", "d": True},
    {"s": "SOL", "n": "솔라나", "d": True},
    {"s": "XRP", "n": "리플", "d": True},
    {"s": "DOGE", "n": "도지코인", "d": True},
    {"s": "BNB", "n": "바이낸스코인", "d": True},
    {"s": "ADA", "n": "카르다노", "d": False},
    {"s": "SUI", "n": "수이", "d": False},
    {"s": "AVAX", "n": "아발란체", "d": False},
    {"s": "LINK", "n": "체인링크", "d": False},
    {"s": "TON", "n": "톤코인", "d": False},
    {"s": "TRX", "n": "트론", "d": False},
    {"s": "DOT", "n": "폴카닷", "d": False},
    {"s": "LTC", "n": "라이트코인", "d": False},
    {"s": "BCH", "n": "비트코인캐시", "d": False},
    {"s": "APT", "n": "앱토스", "d": False},
    {"s": "ARB", "n": "아비트럼", "d": False},
    {"s": "OP", "n": "옵티미즘", "d": False},
    {"s": "PEPE", "n": "페페", "d": False},
    {"s": "SHIB", "n": "시바이누", "d": False},
    {"s": "NEAR", "n": "니어", "d": False},
    {"s": "ATOM", "n": "코스모스", "d": False},
    {"s": "FIL", "n": "파일코인", "d": False},
    {"s": "ETC", "n": "이더리움클래식", "d": False},
]

# 코인 추출: 티커(대문자 단어 경계) + 풀네임(대소문자 무시) + 한국어 이름
COIN_PATTERNS = {
    "BTC": (r"\bBTC\b|\$BTC\b", ["bitcoin"], ["비트코인"]),
    "ETH": (r"\bETH\b|\$ETH\b", ["ethereum", "ether "], ["이더리움", "이더리움"]),
    "SOL": (r"\bSOL\b|\$SOL\b", ["solana"], ["솔라나"]),
    "XRP": (r"\bXRP\b|\$XRP\b", ["ripple"], ["리플", "엑스알피"]),
    "DOGE": (r"\bDOGE\b|\$DOGE\b", ["dogecoin"], ["도지코인", "도지"]),
    "BNB": (r"\bBNB\b|\$BNB\b", ["binance coin"], ["바이낸스코인"]),
    "ADA": (r"\bADA\b|\$ADA\b", ["cardano"], ["카르다노"]),
    "SUI": (r"\bSUI\b|\$SUI\b", ["sui network"], ["수이"]),
    "AVAX": (r"\bAVAX\b|\$AVAX\b", ["avalanche"], ["아발란체"]),
    "LINK": (r"\bLINK\b|\$LINK\b", ["chainlink"], ["체인링크"]),
    "TON": (r"\bTON\b|\$TON\b", ["toncoin", "ton coin"], ["톤코인"]),
    "TRX": (r"\bTRX\b|\$TRX\b", ["tron"], ["트론"]),
    "DOT": (r"\bDOT\b|\$DOT\b", ["polkadot"], ["폴카닷"]),
    "LTC": (r"\bLTC\b|\$LTC\b", ["litecoin"], ["라이트코인"]),
    "BCH": (r"\bBCH\b|\$BCH\b", ["bitcoin cash"], ["비트코인캐시"]),
    "APT": (r"\bAPT\b|\$APT\b", ["aptos"], ["앱토스"]),
    "ARB": (r"\bARB\b|\$ARB\b", ["arbitrum"], ["아비트럼"]),
    "OP": (r"\bOP\b|\$OP\b", ["optimism"], ["옵티미즘"]),
    "PEPE": (r"\bPEPE\b|\$PEPE\b", ["pepe"], ["페페"]),
    "SHIB": (r"\bSHIB\b|\$SHIB\b", ["shiba inu"], ["시바이누"]),
    "NEAR": (r"\bNEAR\b|\$NEAR\b", ["near protocol"], ["니어프로토콜"]),
    "ATOM": (r"\bATOM\b|\$ATOM\b", ["cosmos"], ["코스모스"]),
    "FIL": (r"\bFIL\b|\$FIL\b", ["filecoin"], ["파일코인"]),
    "ETC": (r"\bETC\b|\$ETC\b", ["ethereum classic"], ["이더리움클래식"]),
}
COIN_NAME_MAP = {
    "bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL", "xrp": "XRP", "ripple": "XRP",
    "dogecoin": "DOGE", "binance coin": "BNB", "bnb": "BNB", "cardano": "ADA",
    "sui": "SUI", "avalanche": "AVAX", "chainlink": "LINK", "toncoin": "TON",
    "tron": "TRX", "polkadot": "DOT", "litecoin": "LTC", "bitcoin cash": "BCH",
    "aptos": "APT", "arbitrum": "ARB", "optimism": "OP", "pepe": "PEPE",
    "shiba inu": "SHIB", "near": "NEAR", "cosmos": "ATOM", "filecoin": "FIL",
    "ethereum classic": "ETC", "bittensor": "", "sui network": "SUI",
}

# ---------------------------------------------------------------------------
# 호재/악재 결정론적 키워드 점수제 (강 ±2 / 약 ±1, net ≥ ±2 만 호재/악재)
# ---------------------------------------------------------------------------
EN_KEYWORDS = [
    # 호재 — 강 (+2)
    ("surge", 2, r"\bsurg(e|es|ed|ing)\b"),
    ("soar", 2, r"\bsoar(s|ed|ing)?\b"),
    ("rally", 2, r"\brall(y|ies|ied)\b"),
    ("breakout", 2, r"\bbreak\s?outs?\b"),
    ("all-time high", 2, r"\ball[\- ]time high\b"),
    ("record high", 2, r"\brecord[\- ]high\b"),
    ("new high", 2, r"\bnew high\b"),
    ("bullish", 2, r"\bbullish\b"),
    ("inflow", 2, r"\binflows?\b"),
    ("approval", 2, r"\bapprov(e|es|ed|ing|al|als)\b"),
    ("adopt", 2, r"\badopt(s|ed|ion|ing)?\b"),
    ("burn", 2, r"\bburn(s|ed|ing)?\b"),
    ("rebound", 2, r"\brebound(s|ed|ing)?\b"),
    ("skyrocket", 2, r"\bskyrocket(s|ed|ing)?\b"),
    # 호재 — 약 (+1)
    ("gain", 1, r"\bgain(s|ed|ing)?\b"),
    ("rise", 1, r"\bris(e|es|ing|en)\b|\brose\b"),
    ("climb", 1, r"\bclimb(s|ed|ing)?\b"),
    ("partnership", 1, r"\bpartnerships?\b"),
    ("upgrade", 1, r"\bupgrad(e|es|ed|ing)\b"),
    ("launch", 1, r"\blaunch(es|ed|ing)?\b"),
    ("listing", 1, r"\blistings?\b"),
    ("demand", 1, r"\bdemand(s|ing)?\b"),
    ("expansion", 1, r"\bexpan(d|ds|ded|ding|sion|sions)\b"),
    ("optimism", 1, r"\boptimis(m|tic)\b"),
    ("recovery", 1, r"\brecover(y|ies|ed|ing)\b"),
    ("support", 1, r"\bsupport(s|ed|ing)?\b"),
    ("strong", 1, r"\bstrong(er|est)?\b"),
    # 악재 — 강 (-2)
    ("plunge", -2, r"\bplung(e|es|ed|ing)\b"),
    ("plummet", -2, r"\bplummet(s|ed|ing)?\b"),
    ("crash", -2, r"\bcrash(es|ed|ing)?\b"),
    ("hack", -2, r"\bhack(s|ed|ing|er|ers)?\b"),
    ("exploit", -2, r"\bexploit(s|ed|ing|ation)?\b"),
    ("breach", -2, r"\bbreach(es|ed|ing)?\b"),
    ("stolen", -2, r"\bstolen\b|\bsteal(s|ing)?\b"),
    ("drain", -2, r"\bdrain(s|ed|ing|age)?\b"),
    ("crackdown", -2, r"\bcrackdowns?\b"),
    ("ban", -2, r"\bban(s|ned|ning)?\b"),
    ("delist", -2, r"\bdelist(s|ed|ing)?\b"),
    ("liquidation", -2, r"\bliquidat(e|es|ed|ing|ion|ions)\b"),
    ("outflow", -2, r"\boutflows?\b"),
    ("sell-off", -2, r"\bsell[\- ]?offs?\b"),
    ("bankruptcy", -2, r"\bbankrupt(cy|cies|pt)?\b"),
    ("fraud", -2, r"\bfraud(s|ulent)?\b"),
    ("scam", -2, r"\bscam(s|med|mer|mers)?\b"),
    ("bearish", -2, r"\bbearish\b"),
    ("theft", -2, r"\btheft\b"),
    ("attack", -2, r"\battack(s|ed|ing|er|ers)?\b"),
    ("halt", -2, r"\bhalt(s|ed|ing)?\b"),
    ("suspend", -2, r"\bsuspend(s|ed|ing|sion|sions)?\b"),
    ("seizure", -2, r"\bseiz(e|es|ed|ure|ures)\b"),
    ("collapse", -2, r"\bcollaps(e|es|ed|ing)\b"),
    ("tumble", -2, r"\btumbl(e|es|ed|ing)\b"),
    # 악재 — 약 (-1)
    ("drop", -1, r"\bdrop(s|ped|ping)?\b"),
    ("fall", -1, r"\bfall(s|ing)?\b|\bfell\b"),
    ("decline", -1, r"\bdeclin(e|es|ed|ing)\b"),
    ("slump", -1, r"\bslump(s|ed|ing)?\b"),
    ("lawsuit", -1, r"\blawsuits?\b"),
    ("sue", -1, r"\bsue(s|d|ing)?\b|\bsuing\b"),
    ("warn", -1, r"\bwarn(s|ed|ing)?\b"),
    ("risk", -1, r"\brisk(s|y|ier)?\b"),
    ("probe", -1, r"\bprobe(s|d|ing)?\b"),
    ("loss", -1, r"\bloss(es)?\b"),
    ("concern", -1, r"\bconcern(s|ed|ing)?\b"),
    ("pressure", -1, r"\bpressure(s|d)?\b"),
    ("fear", -1, r"\bfear(s|ful|ed)?\b"),
    ("doubt", -1, r"\bdoubt(s|ed|ful)?\b"),
    ("skeptic", -1, r"\bskeptic(al|ism|s)?\b"),
    ("delay", -1, r"\bdelay(s|ed|ing)?\b"),
    ("weak", -1, r"\bweak(ness|er|est)?\b"),
]
EN_BULL = [(w, wt, re.compile(p, re.I)) for w, wt, p in EN_KEYWORDS if wt > 0]
EN_BEAR = [(w, wt, re.compile(p, re.I)) for w, wt, p in EN_KEYWORDS if wt < 0]

KO_BULL_STRONG = ["급등", "돌파", "최고치", "신고가", "강세", "반등", "호재", "유입", "승인",
                  "사상 최대", "급증", "껑충", "상승 전환", "최대치", "역대급"]
KO_BULL_WEAK = ["상승", "회복", "채택", "호조", "매수", "상향", "확대", "기대", "제휴", "출시", "상장"]
KO_BEAR_STRONG = ["급락", "폭락", "추락", "약세", "손절", "청산", "악재", "해킹", "탈취", "유출",
                  "상장폐지", "파산", "사기", "손실", "저점", "중단", "공격", "먹튀"]
KO_BEAR_WEAK = ["하락", "소송", "제재", "단속", "금지", "경고", "우려", "리스크", "조정", "매도",
                "위험", "논란", "조사", "지연", "부진", "불안"]


def classify(text, lang):
    """결정론적 키워드 점수제. 반환: (label, score, basis, conf)."""
    if not text:
        return "중립", 0, [], 45
    hits_bull, hits_bear = [], []
    if lang == "ko":
        t = text
        # '상장'이 '상장폐지' 안에서 잘못 잡히지 않게
        t_no_delist = t.replace("상장폐지", "")
        for w in KO_BULL_STRONG:
            if w in t:
                hits_bull.append((w, 2))
        for w in KO_BULL_WEAK:
            if w in t_no_delist:
                hits_bull.append((w, 1))
        for w in KO_BEAR_STRONG:
            if w in t:
                hits_bear.append((w, -2))
        for w in KO_BEAR_WEAK:
            if w in t:
                hits_bear.append((w, -1))
    else:
        low = text.lower()
        for w, wt, p in EN_BULL:
            if p.search(low):
                hits_bull.append((w, wt))
        for w, wt, p in EN_BEAR:
            if p.search(low):
                hits_bear.append((w, wt))

    bull = sum(wt for _, wt in hits_bull)
    bear = sum(-wt for _, wt in hits_bear)
    net = bull - bear
    basis_all = sorted(hits_bull + hits_bear, key=lambda x: -abs(x[1]))
    basis = [w for w, _ in basis_all[:5]]

    if net >= 2:
        label = "호재"
        conf = min(85, 55 + 8 * min(abs(net), 4))
        basis = [w for w, _ in sorted(hits_bull, key=lambda x: -x[1])[:5]]
    elif net <= -2:
        label = "악재"
        conf = min(85, 55 + 8 * min(abs(net), 4))
        basis = [w for w, _ in sorted(hits_bear, key=lambda x: -x[1])[:5]]
    else:
        label = "중립"
        if bull and bear:
            conf = 40
        elif abs(net) == 0:
            conf = 50
        else:
            conf = 45
        basis = basis
    return label, net, basis, conf


URGENT_TITLE = re.compile(r"breaking|urgent|just in|속보|긴급|flash sale|developing", re.I)
URGENT_NOTICE = re.compile(
    r"delist|상장폐지|거래.{0,4}(중지|중단)|trading halt|security incident|lost funds|점검|maintenance",
    re.I,
)
IMPORTANT_WORDS = re.compile(
    r"\bETF\b|\bSEC\b|\bFed\b|FOMC|\bCPI\b|interest rate|금리|연준|규제|regulation|listing|상장|"
    r"approval|승인|hack|해킹|halving|반감기|liquidation|청산|whale|고래|\bban\b|금지|bankrupt|파산|"
    r"inflow|outflow|유입|유출|all-time high|사상 최대|신고가|최고치|record high|stablecoin|스테이블코인",
    re.I,
)


def importance_of(it, now):
    text = (it.get("title") or "") + " " + (it.get("summary") or "")
    if it.get("important"):
        return "긴급"
    if URGENT_TITLE.search(it.get("title") or ""):
        return "긴급"
    if it.get("group") == "notice" and URGENT_NOTICE.search(it.get("title") or ""):
        return "긴급"
    age = now - it.get("ts", 0)
    if it.get("label") == "악재" and abs(it.get("score", 0)) >= 4 and age <= 6 * 3600:
        return "긴급"
    if (it.get("label") in ("호재", "악재") or it.get("group") == "notice"
            or IMPORTANT_WORDS.search(text) or age <= 45 * 60):
        return "중요"
    return "일반"


# ---------------------------------------------------------------------------
# SQLite
# ---------------------------------------------------------------------------
def db():
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=6.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS source_cache(
            source TEXT PRIMARY KEY,
            attempt_at REAL NOT NULL,
            fetched_at REAL,
            ok INTEGER NOT NULL,
            latency_ms INTEGER,
            error TEXT,
            items_json TEXT,
            newest_ts REAL
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS translations(
            h TEXT PRIMARY KEY,
            src TEXT NOT NULL,
            dst TEXT NOT NULL,
            engine TEXT NOT NULL,
            created_at REAL NOT NULL
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS snapshot(
            id INTEGER PRIMARY KEY CHECK (id = 1),
            saved_at REAL NOT NULL,
            payload_json TEXT NOT NULL
        )"""
    )
    return conn


# ---------------------------------------------------------------------------
# 공통 유틸
# ---------------------------------------------------------------------------
_WS = re.compile(r"\s+")


class _TextExtractor(HTMLParser):
    """bs4 없이(표준 라이브러리만) HTML → 텍스트. 태그 경계는 공백으로."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.skip += 1
        else:
            self.parts.append(" ")

    def handle_endtag(self, tag):
        if tag in ("script", "style") and self.skip:
            self.skip -= 1
        else:
            self.parts.append(" ")

    def handle_data(self, data):
        if not self.skip:
            self.parts.append(data)


def strip_html(s):
    if not s:
        return ""
    try:
        p = _TextExtractor()
        p.feed(s)
        p.close()
        txt = "".join(p.parts)
    except Exception:
        txt = re.sub(r"<[^>]+>", " ", s)
    txt = html.unescape(txt)
    txt = txt.replace("\u200b", "").replace("\u200c", "").replace("\u200d", "").replace("\ufeff", "")
    txt = txt.replace("\xa0", " ").replace("\u2019", "'").replace("\u2018", "'")
    txt = txt.replace("\u201c", '"').replace("\u201d", '"')
    return _WS.sub(" ", txt).strip()


_WP_POST = re.compile(r"\s*The post .*? appeared first on .*?\.?\s*$", re.I)
_BLOCKMEDIA_PREFIX = re.compile(r"^\[블록미디어[^\]]*\]\s*")


def clean_summary(s):
    t = strip_html(s)
    t = _WP_POST.sub("", t).strip()
    t = _BLOCKMEDIA_PREFIX.sub("", t).strip()
    t = re.sub(r"(Read more|Continue reading).{0,60}$", "", t, flags=re.I).strip()
    return t


def clean_title(s):
    t = strip_html(s)
    return t.strip(" -|·")


def parse_rfc822(s):
    try:
        from email.utils import parsedate_to_datetime
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.timestamp()
    except Exception:
        return None


def parse_iso(s):
    if not s:
        return None
    try:
        x = str(s).strip().replace("Z", "+00:00")
        dt = datetime.datetime.fromisoformat(x)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.timestamp()
    except Exception:
        return None


def make_excerpt(text, target_min=160, target_max=220):
    t = clean_summary(text)
    if not t or len(t) < 30:
        return ""
    if len(t) <= target_max:
        return t
    sents = re.split(r"(?<=[.!?。！？])\s+", t)
    out = ""
    for s in sents:
        s = s.strip()
        if not s:
            continue
        cand = (out + " " + s).strip() if out else s
        if len(cand) > target_max:
            if len(out) >= 140:
                break
            room = target_max - len(out) - (1 if out else 0)
            piece = s[:room].rstrip()
            if len(piece) > 20:
                cut = piece.rfind(" ")
                if cut > 60:
                    piece = piece[:cut]
                out = (out + " " + piece).strip() if out else piece
            break
        out = cand
        if len(out) >= target_min:
            break
    if len(out) < 40:
        out = t[:target_max]
    return out.rstrip(" .,") + "…"


# ---------------------------------------------------------------------------
# 소스 어댑터 (각각 raw item 리스트 반환)
# raw item: {title, summary, link, ts, tag, important, flash, coins_hint}
# ---------------------------------------------------------------------------
def _get(url, headers=None, params=None, timeout=4.2):
    h = dict(BASE_HEADERS)
    if headers:
        h.update(headers)
    r = requests.get(url, headers=h, params=params, timeout=timeout)
    r.raise_for_status()
    return r


def _local(tag):
    return tag.split("}")[-1] if isinstance(tag, str) else ""


def _child_text(el, name):
    for c in el:
        if _local(c.tag) == name:
            return c.text or ""
    return ""


def _parse_rss_xml(xml_bytes):
    try:
        return ET.fromstring(xml_bytes)
    except ET.ParseError:
        cleaned = re.sub(rb"[\x00-\x08\x0b\x0c\x0e-\x1f]", b"", xml_bytes)
        return ET.fromstring(cleaned)


def _rss_items(xml_bytes, limit=30, want_summary=True, strip_source_suffix=False):
    """RSS XML → raw item 리스트 (제목·링크·pubDate·description). 표준 라이브러리 xml.etree 사용."""
    root = _parse_rss_xml(xml_bytes)
    out = []
    for it in root.iter():
        if _local(it.tag) != "item":
            continue
        if len(out) >= limit:
            break
        title = clean_title(_child_text(it, "title"))
        link = _child_text(it, "link").strip()
        src_name = clean_title(_child_text(it, "source"))
        if strip_source_suffix and src_name and title.endswith(" - " + src_name):
            title = title[: -(len(src_name) + 3)].strip()
        ts = parse_rfc822(_child_text(it, "pubDate").strip())
        if not ts or not title or not link:
            continue
        summary = ""
        if want_summary and not strip_source_suffix:
            summary = clean_summary(_child_text(it, "description"))
        out.append({
            "title": title, "summary": summary, "link": link, "ts": ts,
            "tag": src_name if strip_source_suffix else "", "important": False,
            "flash": False, "coins_hint": [],
        })
    return out


def fetch_coinness():
    r = _get(
        "https://api.coinness.com/feed/v3/breaking-news",
        params={"languageCode": "ko", "limit": "30"},
        headers={"Origin": "https://coinness.com", "Referer": "https://coinness.com/",
                 "Accept": "application/json"},
        timeout=4.2,
    )
    data = r.json()
    out = []
    for x in data if isinstance(data, list) else []:
        title = clean_title(x.get("title") or "")
        if not title:
            continue
        ts = parse_iso(x.get("publishAt"))
        if not ts:
            continue
        content = clean_summary(x.get("content") or "")
        link = x.get("link") or ""
        if not link:
            link = "https://coinness.com/news/%s" % x.get("id")
        hint = []
        if x.get("quickOrderCode"):
            hint.append(x["quickOrderCode"])
        out.append({
            "title": title, "summary": content, "link": link, "ts": ts,
            "tag": "속보", "important": bool(x.get("isImportant")), "flash": True,
            "coins_hint": hint,
        })
    if not out:
        raise RuntimeError("empty coinness feed")
    return out


def fetch_cmc():
    r = _get("https://api.coinmarketcap.com/content/v3/news", params={"size": "20"},
             headers={"Accept": "application/json"}, timeout=4.2)
    data = r.json().get("data") or []
    out = []
    for x in data:
        meta = x.get("meta") or {}
        mlang = str(meta.get("language") or "en").lower()
        # CMC에는 간혹 터키어 등 비영어/비한국어 기사가 섞여 온다 → 오번역을 막기 위해 제외
        if mlang not in ("en", "ko"):
            continue
        title = clean_title(meta.get("title") or "")
        if not title:
            continue
        ts = parse_iso(meta.get("releasedAt") or x.get("createdAt"))
        if not ts:
            continue
        link = meta.get("sourceUrl") or ""
        if not link:
            link = "https://coinmarketcap.com/community/articles/%s/" % (x.get("slug") or "")
        hints = [a.get("name") for a in (x.get("assets") or []) if a.get("name")]
        out.append({
            "title": title, "summary": clean_summary(meta.get("subtitle") or ""),
            "link": link, "ts": ts, "tag": meta.get("sourceName") or "",
            "important": False, "flash": False, "coins_hint": hints,
            "lang": "ko" if mlang == "ko" else "en",
        })
    if not out:
        raise RuntimeError("empty cmc news")
    return out


def fetch_coinspeaker():
    r = _get("https://www.coinspeaker.com/feed/", timeout=4.2)
    return _rss_items(r.content, limit=12)


def fetch_utoday():
    r = _get("https://u.today/rss", timeout=4.2)
    items = _rss_items(r.content, limit=40)
    # 48시간 창 안에서 최신 16건만
    items.sort(key=lambda x: x["ts"], reverse=True)
    return items[:16]


def fetch_bitcoincom():
    r = _get("https://news.bitcoin.com/feed/", timeout=4.2)
    return _rss_items(r.content, limit=12)


def fetch_gnews_en():
    r = _get(
        "https://news.google.com/rss/search",
        params={"q": "(bitcoin OR cryptocurrency OR crypto) when:1d", "hl": "en-US", "gl": "US", "ceid": "US:en"},
        timeout=4.5,
    )
    items = _rss_items(r.content, limit=40, want_summary=False, strip_source_suffix=True)
    items.sort(key=lambda x: x["ts"], reverse=True)
    return items[:16]


def fetch_gnews_kr():
    r = _get(
        "https://news.google.com/rss/search",
        params={"q": "(암호화폐 OR 비트코인 OR 이더리움) when:1d", "hl": "ko", "gl": "KR", "ceid": "KR:ko"},
        timeout=4.5,
    )
    items = _rss_items(r.content, limit=40, want_summary=False, strip_source_suffix=True)
    items.sort(key=lambda x: x["ts"], reverse=True)
    return items[:20]


def fetch_blockmedia():
    r = _get("https://www.blockmedia.co.kr/feed", timeout=4.2)
    return _rss_items(r.content, limit=12)


def fetch_bithumb():
    r = _get("https://api.bithumb.com/v1/notices", headers={"Accept": "application/json"}, timeout=4.2)
    data = r.json()
    out = []
    for x in data if isinstance(data, list) else []:
        title = clean_title(x.get("title") or "")
        if not title:
            continue
        pub = x.get("published_at") or ""
        ts = None
        try:
            dt = datetime.datetime.strptime(pub[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
            ts = dt.timestamp()
        except Exception:
            ts = parse_iso(pub)
        if not ts:
            continue
        cats = x.get("categories") or []
        out.append({
            "title": title, "summary": "", "link": x.get("pc_url") or "https://feed.bithumb.com/notice",
            "ts": ts, "tag": "/".join(cats[:2]), "important": False, "flash": False, "coins_hint": [],
        })
    if not out:
        raise RuntimeError("empty bithumb notices")
    return out


BINANCE_CATALOGS = {49: "뉴스", 48: "신규상장", 161: "상장폐지"}


def fetch_binance():
    out, errs = [], []
    for cid, cname in BINANCE_CATALOGS.items():
        try:
            r = _get(
                "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query",
                params={"type": "1", "pageNo": "1", "pageSize": "10", "catalogId": str(cid)},
                headers={"Accept": "application/json"}, timeout=3.5,
            )
            cats = ((r.json() or {}).get("data") or {}).get("catalogs") or []
            arts = (cats[0].get("articles") or []) if cats else []
            for a in arts:
                title = clean_title(a.get("title") or "")
                ts = (a.get("releaseDate") or 0) / 1000.0
                if not title or not ts:
                    continue
                out.append({
                    "title": title, "summary": "",
                    "link": "https://www.binance.com/en/support/announcement/detail/%s" % a.get("code"),
                    "ts": ts, "tag": cname, "important": False, "flash": False, "coins_hint": [],
                })
        except Exception as e:  # 카탈로그 하나 실패해도 나머지 유지
            errs.append("%s:%s" % (cid, type(e).__name__))
    if not out:
        raise RuntimeError("binance failed " + ",".join(errs))
    out.sort(key=lambda x: x["ts"], reverse=True)
    return out[:24]


OKX_ANN_TAG = {
    "announcements-new-listings": "신규상장",
    "announcements-delistings": "상장폐지",
    "announcements-product-updates": "상품",
    "announcements-trading-updates": "거래",
    "trading-updates-us-aus": "거래",
    "announcements-api": "API",
    "announcements-maintenance-updates": "점검",
}


def fetch_okx():
    r = _get(
        "https://www.okx.com/api/v5/support/announcements",
        headers={"Accept-Language": "en-US", "Accept": "application/json"}, timeout=4.2,
    )
    j = r.json()
    data = j.get("data") or []
    details = (data[0].get("details") or []) if data else []
    out = []
    for x in details:
        title = clean_title(x.get("title") or "")
        ts = (int(x["pTime"]) / 1000.0) if x.get("pTime") else None
        if not title or not ts:
            continue
        out.append({
            "title": title, "summary": "", "link": x.get("url") or "https://www.okx.com/help",
            "ts": ts, "tag": OKX_ANN_TAG.get(x.get("annType") or "", "공지"),
            "important": False, "flash": False, "coins_hint": [],
        })
    if not out:
        raise RuntimeError("empty okx announcements")
    out.sort(key=lambda x: x["ts"], reverse=True)
    return out[:20]


FETCHERS = {
    "coinness": fetch_coinness,
    "cmc": fetch_cmc,
    "coinspeaker": fetch_coinspeaker,
    "utoday": fetch_utoday,
    "bitcoincom": fetch_bitcoincom,
    "gnews_en": fetch_gnews_en,
    "gnews_kr": fetch_gnews_kr,
    "blockmedia": fetch_blockmedia,
    "bithumb": fetch_bithumb,
    "binance": fetch_binance,
    "okx": fetch_okx,
}


def fetch_one(spec):
    t0 = time.time()
    try:
        items = FETCHERS[spec["key"]]()
        return spec["key"], items, int((time.time() - t0) * 1000), None
    except Exception as e:
        msg = type(e).__name__
        if isinstance(e, requests.HTTPError) and e.response is not None:
            msg = "HTTP %s" % e.response.status_code
        elif isinstance(e, requests.Timeout):
            msg = "timeout"
        else:
            s = str(e)
            if s:
                msg = "%s: %s" % (msg, s[:80])
        return spec["key"], None, int((time.time() - t0) * 1000), msg


# ---------------------------------------------------------------------------
# 정규화 · 중복 병합
# ---------------------------------------------------------------------------
def norm_link(u):
    if not u:
        return ""
    try:
        p = urllib.parse.urlsplit(u.strip())
        host = p.netloc.lower()
        if host.startswith("www."):
            host = host[4:]
        qs = urllib.parse.parse_qsl(p.query, keep_blank_values=False)
        keep = [(k, v) for k, v in qs
                if not k.lower().startswith("utm_") and k.lower() not in ("oc", "hl", "gl", "ceid", "fbclid", "gclid", "ref")]
        path = p.path.rstrip("/")
        out = host + path
        if keep:
            out += "?" + urllib.parse.urlencode(sorted(keep))
        return out
    except Exception:
        return u.strip().lower()


_TITLE_PUNCT = re.compile(r"[^0-9a-zA-Z가-힣$%\s]")
STOPWORDS = {
    "the", "a", "an", "and", "or", "of", "to", "in", "on", "for", "with", "as", "at", "by",
    "from", "is", "are", "was", "were", "be", "after", "over", "amid", "into", "its", "it",
    "that", "this", "will", "has", "have", "had", "new", "says", "say", "said", "about",
    "but", "not", "more", "than", "up", "out", "now", "how", "why", "what", "who", "can",
}


def title_tokens(title):
    t = _TITLE_PUNCT.sub(" ", (title or "").lower())
    toks = set()
    for w in t.split():
        if len(w) < 2:
            continue
        if w in STOPWORDS:
            continue
        toks.add(w)
    return toks


def jaccard(a, b):
    if not a or not b:
        return 0.0
    return len(a & b) / float(len(a | b))


def extract_coins(text, hints=None):
    found = []
    for sym, (tick_pat, names, ko_names) in COIN_PATTERNS.items():
        if tick_pat and re.search(tick_pat, text):
            found.append(sym)
            continue
        low = text.lower()
        if any(n in low for n in names) or any(k in text for k in ko_names):
            found.append(sym)
    for h in (hints or []):
        h = (h or "").strip()
        sym = None
        if h.upper() in COIN_PATTERNS:
            sym = h.upper()
        else:
            sym = COIN_NAME_MAP.get(h.lower())
        if sym and sym in COIN_PATTERNS and sym not in found:
            found.append(sym)
    return found


def normalize_item(spec, raw, now):
    title = clean_title(raw.get("title") or "")
    if not title:
        return None
    ts = raw.get("ts") or 0
    if ts > now + 1800:
        ts = now
    max_age = NOTICE_MAX_AGE_SEC if spec["group"] == "notice" else NEWS_MAX_AGE_SEC
    if now - ts > max_age:
        return None
    summary = clean_summary(raw.get("summary") or "")
    link = (raw.get("link") or "").strip()
    id_src = norm_link(link) or title.lower()
    iid = spec["key"] + ":" + hashlib.sha1(id_src.encode("utf-8")).hexdigest()[:10]
    return {
        "id": iid,
        "skey": spec["key"],
        "source": spec["name"],
        "tier": spec["tier"],
        "group": spec["group"],
        "lang": raw.get("lang") or spec["lang"],
        "tag": (raw.get("tag") or "").strip() or None,
        "title": title,
        "summary": summary,
        "link": link,
        "ts": ts,
        "important": bool(raw.get("important")),
        "flash": bool(spec.get("flash")) or bool(raw.get("flash")),
        "coins_hint": raw.get("coins_hint") or [],
        "coins": extract_coins(
            title + " " + summary + " " + " ".join(raw.get("coins_hint") or []),
            raw.get("coins_hint"),
        ),
        "norm_link": norm_link(link),
        "tokens": title_tokens(title),
    }


def rep_rank(it):
    """대표 아이템 선정: 요약 유무 → 요약 길이 → 최신성. (공지는 요약이 없어도 정보성 높음)"""
    has_sum = 1 if len(it["summary"]) >= 50 else 0
    len_sum = min(len(it["summary"]), 300)
    is_notice = 1 if it["group"] == "notice" else 0
    fresh = it["ts"] / 1e11
    return has_sum * 1000 + len_sum * 0.1 + is_notice * 120 + fresh


def merge_duplicates(items):
    """URL 정규화 일치 + 제목 토큰 Jaccard ≥ 0.6 → 같은 사건 병합."""
    groups = []  # {"items": [..], "links": set, "tokens": set}
    # 토큰이 많은(정보량 많은) 제목부터 비교 기준으로 삼기 위해 시간 내림차순 유지
    items_sorted = sorted(items, key=lambda x: x["ts"], reverse=True)
    for it in items_sorted:
        matched = None
        it_coins = set(it.get("coins") or [])
        for g in groups:
            if it["norm_link"] and it["norm_link"] in g["links"]:
                matched = g
                break
            # 서로 다른 종목(예: "XRP price..." vs "SOL price...")은 토큰이 비슷해도 다른 사건
            if it_coins and g["coins"] and not (it_coins & g["coins"]):
                continue
            if it["tokens"] and g["tokens"]:
                # 대표 그룹 토큰(가장 토큰 많은 멤버)과 비교
                if jaccard(it["tokens"], g["tokens"]) >= 0.6:
                    matched = g
                    break
                for m in g["items"][1:]:
                    if jaccard(it["tokens"], m["tokens"]) >= 0.6:
                        matched = g
                        break
                if matched:
                    break
        if matched is None:
            groups.append({"items": [it], "links": {it["norm_link"]} if it["norm_link"] else set(),
                           "tokens": set(it["tokens"]), "coins": set(it_coins)})
        else:
            matched["items"].append(it)
            if it["norm_link"]:
                matched["links"].add(it["norm_link"])
            matched["coins"] |= it_coins
            # 대표 토큰은 가장 토큰 수가 많은 멤버 기준 유지
            if len(it["tokens"]) > len(matched["tokens"]):
                matched["tokens"] = set(it["tokens"])
    out = []
    for g in groups:
        members = sorted(g["items"], key=rep_rank, reverse=True)
        rep = members[0]
        rel = []
        for m in members[1:][:6]:
            rel.append({
                "source": m["source"], "skey": m["skey"], "title": m["title"],
                "link": m["link"], "ts": int(m["ts"]), "lang": m["lang"],
            })
        out.append({"rep": rep, "members": members, "related": rel})
    out.sort(key=lambda g: g["rep"]["ts"], reverse=True)
    return out


# ---------------------------------------------------------------------------
# 번역 (Google gtx 주 경로 → 캐시 → MyMemory 폴백)
# ---------------------------------------------------------------------------
def _sha1(t):
    return hashlib.sha1(t.encode("utf-8")).hexdigest()


def gtx_batch(lines, timeout=GTX_TIMEOUT):
    safe = [re.sub(r"\s+", " ", x).strip() for x in lines]
    q = "\n".join(safe)
    r = requests.get(
        "https://translate.googleapis.com/translate_a/single",
        params={"client": "gtx", "sl": "en", "tl": "ko", "dt": "t", "q": q},
        headers={"User-Agent": UA}, timeout=timeout,
    )
    r.raise_for_status()
    j = r.json()
    segs = j[0] if j and isinstance(j[0], list) else []
    text = "".join(seg[0] for seg in segs if seg and isinstance(seg[0], str))
    out = [x.strip() for x in text.split("\n")]
    if len(out) != len(lines) or any(not x for x in out):
        return None
    return out


def mymemory_one(text, timeout=MYMEMORY_TIMEOUT):
    if len(text.encode("utf-8")) > 490:
        return None
    r = requests.get(
        "https://api.mymemory.translated.net/get",
        params={"q": text, "langpair": "en|ko"}, headers={"User-Agent": UA}, timeout=timeout,
    )
    if r.status_code != 200:
        return None
    j = r.json()
    if str(j.get("responseStatus")) != "200":
        return None
    t = ((j.get("responseData") or {}).get("translatedText") or "").strip()
    t = html.unescape(t).strip()
    return t or None


def translate_texts(conn, texts, deadline):
    """texts: list[str] → dict {text: (번역문, engine)}. 캐시 우선, gtx 배치(병렬 3), 실패 시 MyMemory."""
    result = {}
    if not texts:
        return result
    uniq = []
    seen = set()
    for t in texts:
        if not t or t in seen:
            continue
        seen.add(t)
        uniq.append(t)
    hashes = [_sha1(t) for t in uniq]
    cached = {}
    for h in hashes:
        row = conn.execute("SELECT dst, engine FROM translations WHERE h=?", (h,)).fetchone()
        if row and row["dst"]:
            cached[h] = (row["dst"], row["engine"])
    missing = [(t, h) for t, h in zip(uniq, hashes) if h not in cached]
    # 캐시 히트 매핑
    h2t = {h: t for t, h in zip(uniq, hashes)}
    for h, v in cached.items():
        result[h2t[h]] = v

    if missing:
        # 배치: 한 콜에 최대 14줄 / 2,200자
        chunks, cur, cur_len = [], [], 0
        for t, h in missing:
            ln = len(t)
            if cur and (len(cur) >= 14 or cur_len + ln > 2200):
                chunks.append(cur)
                cur, cur_len = [], 0
            cur.append((t, h))
            cur_len += ln + 1
        if cur:
            chunks.append(cur)

        failed_chunks = []
        workers = max(1, min(3, len(chunks)))
        ex = concurrent.futures.ThreadPoolExecutor(max_workers=workers)
        futs = {}
        for ch in chunks:
            to = max(0.8, min(GTX_TIMEOUT, deadline - time.time() + 0.3))
            futs[ex.submit(gtx_batch, [t for t, _ in ch], to)] = ch
        done, pending = concurrent.futures.wait(futs, timeout=max(0.4, deadline - time.time()))
        for f in done:
            ch = futs[f]
            try:
                out = f.result()
            except Exception:
                out = None
            if out:
                now_ts = time.time()
                for (t, h), dst in zip(ch, out):
                    result[t] = (dst, "gtx")
                    try:
                        conn.execute(
                            "INSERT OR REPLACE INTO translations(h, src, dst, engine, created_at) VALUES (?,?,?,?,?)",
                            (h, t, dst, "gtx", now_ts),
                        )
                    except Exception:
                        pass
            else:
                failed_chunks.append(ch)
        for f in pending:
            f.cancel()
            failed_chunks.append(futs[f])
        try:
            ex.shutdown(wait=False)
        except Exception:
            pass
        conn.commit()

        # 폴백: 실패한 청크의 짧은 줄(제목 등 ≤ 200자)만 MyMemory — 호출 수·시간 제한
        for ch in failed_chunks:
            for t, h in ch:
                if time.time() > deadline:
                    break
                if len(t.encode("utf-8")) > 490 or len(t) > 220:
                    continue
                if mymemory_calls[0] >= MYMEMORY_MAX_CALLS:
                    break
                try:
                    mymemory_calls[0] += 1
                    dst = mymemory_one(t)
                except Exception:
                    dst = None
                if dst:
                    result[t] = (dst, "mymemory")
                    try:
                        conn.execute(
                            "INSERT OR REPLACE INTO translations(h, src, dst, engine, created_at) VALUES (?,?,?,?,?)",
                            (h, t, dst, "mymemory", time.time()),
                        )
                    except Exception:
                        pass
            conn.commit()
    return result


mymemory_calls = [0]


# ---------------------------------------------------------------------------
# 피드 빌드
# ---------------------------------------------------------------------------
def _empty_payload():
    return {
        "updated_at": None,
        "updated_ts": 0,
        "counts": {"all": 0, "notice": 0, "global": 0, "kr": 0, "호재": 0, "악재": 0, "중립": 0,
                   "긴급": 0, "중요": 0, "일반": 0},
        "sources_status": [],
        "items": [],
        "coins": COIN_META,
        "meta": {"summary_mode": "extractive", "classify_mode": "keyword-estimate", "max_items": MAX_ITEMS},
        "empty": True,
    }


def _compute_counts(items):
    c = {"all": len(items), "notice": 0, "global": 0, "kr": 0, "호재": 0, "악재": 0, "중립": 0,
         "긴급": 0, "중요": 0, "일반": 0}
    for it in items:
        c[it["group"]] = c.get(it["group"], 0) + 1
        c[it["label"]] = c.get(it["label"], 0) + 1
        c[it["importance"]] = c.get(it["importance"], 0) + 1
    return c


def build_payload(conn, force=False):
    t_start = time.time()
    now = t_start
    mymemory_calls[0] = 0

    rows = {r["source"]: dict(r) for r in conn.execute("SELECT * FROM source_cache").fetchall()}
    results = {}
    to_fetch = []
    for spec in SOURCES:
        k = spec["key"]
        row = rows.get(k)
        ttl = spec["ttl"]
        attempted_recently = row is not None and (now - (row.get("attempt_at") or 0) < ttl)
        # Coinness(내부 API)는 refresh=1 이어도 1분에 1회 이하 호출 유지
        if force and k != "coinness":
            attempted_recently = False
        if row is not None and attempted_recently:
            ok = row.get("ok") == 1
            items = json.loads(row["items_json"]) if row.get("items_json") else []
            stale = False
            err = None
            if ok:
                pass
            else:
                err = row.get("error") or "err"
                fresh_enough = row.get("fetched_at") and (now - row["fetched_at"] < 86400) and items
                if fresh_enough:
                    stale = True
                else:
                    items = []
            results[k] = {
                "items": items, "latency_ms": row.get("latency_ms") or 0,
                "fetched_at": row.get("fetched_at") or now, "error": err, "stale": stale,
            }
        else:
            to_fetch.append(spec)

    if to_fetch:
        ex = concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(to_fetch)))
        futs = {ex.submit(fetch_one, s): s for s in to_fetch}
        done, pending = concurrent.futures.wait(futs, timeout=SOURCE_GUARD_SEC)
        for f in done:
            k, items, lat, err = f.result()
            spec = SOURCE_BY_KEY[k]
            if err is None:
                results[k] = {"items": items, "latency_ms": lat, "fetched_at": time.time(),
                              "error": None, "stale": False}
                conn.execute(
                    "INSERT OR REPLACE INTO source_cache(source, attempt_at, fetched_at, ok, latency_ms, error, items_json, newest_ts) "
                    "VALUES (?,?,?,?,?,?,?,?)",
                    (k, time.time(), time.time(), 1, lat, None, json.dumps(items, ensure_ascii=False),
                     max((x.get("ts") or 0) for x in items) if items else 0),
                )
            else:
                row = rows.get(k)
                old_items = json.loads(row["items_json"]) if row and row.get("items_json") else []
                old_ok = bool(row and row.get("fetched_at") and (time.time() - row["fetched_at"] < 86400) and old_items)
                results[k] = {
                    "items": old_items if old_ok else [], "latency_ms": lat,
                    "fetched_at": (row.get("fetched_at") if old_ok else time.time()) or time.time(),
                    "error": err, "stale": old_ok,
                }
                conn.execute(
                    "INSERT OR REPLACE INTO source_cache(source, attempt_at, fetched_at, ok, latency_ms, error, items_json, newest_ts) "
                    "VALUES (?,?,?,?,?,?,?,?)",
                    (k, time.time(), row.get("fetched_at") if row else None, 0, lat, err,
                     row.get("items_json") if row else None, row.get("newest_ts") if row else None),
                )
        for f in pending:
            f.cancel()
            spec = futs[f]
            k = spec["key"]
            row = rows.get(k)
            old_items = json.loads(row["items_json"]) if row and row.get("items_json") else []
            old_ok = bool(row and row.get("fetched_at") and (time.time() - row["fetched_at"] < 86400) and old_items)
            results[k] = {
                "items": old_items if old_ok else [], "latency_ms": int((time.time() - t_start) * 1000),
                "fetched_at": (row.get("fetched_at") if old_ok else time.time()) or time.time(),
                "error": "timeout>%.1fs" % SOURCE_GUARD_SEC, "stale": old_ok,
            }
            conn.execute(
                "INSERT OR REPLACE INTO source_cache(source, attempt_at, fetched_at, ok, latency_ms, error, items_json, newest_ts) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (k, time.time(), row.get("fetched_at") if row else None, 0,
                 results[k]["latency_ms"], results[k]["error"],
                 row.get("items_json") if row else None, row.get("newest_ts") if row else None),
            )
        try:
            ex.shutdown(wait=False)
        except Exception:
            pass
        conn.commit()

    # ── 정규화 + 출처 상태
    all_items = []
    sources_status = []
    for spec in SOURCES:
        k = spec["key"]
        res = results.get(k) or {"items": [], "latency_ms": 0, "fetched_at": now, "error": "no result", "stale": False}
        raw_items = res.get("items") or []
        norm = []
        for r in raw_items:
            it = normalize_item(spec, r, now)
            if it:
                norm.append(it)
        all_items.extend(norm)

        if res.get("stale"):
            status = "stale"
        elif res.get("error"):
            status = "err"
        else:
            status = "ok"
        newest = max((it["ts"] for it in norm), default=None)
        lag_min = round((now - newest) / 60.0, 1) if newest else None
        sources_status.append({
            "key": k,
            "name": spec["name"],
            "tier": spec["tier"],
            "group": spec["group"],
            "status": status,
            "latency_ms": res.get("latency_ms") or 0,
            "lag_min": lag_min,
            "items": len(norm),
            "fetched_at": int(res.get("fetched_at") or now),
            "error": res.get("error"),
        })

    # ── 중복 병합
    groups = merge_duplicates(all_items)

    # ── 그룹 밸런스: 글로벌 ≤ 24 / 국내 ≤ 20 / 공지 ≤ 16, 전체 ≤ 60 (최신순)
    quota = {"global": 24, "kr": 20, "notice": 16}
    picked = []
    used = {"global": 0, "kr": 0, "notice": 0}
    for g in groups:
        grp = g["rep"]["group"]
        if used.get(grp, 0) >= quota.get(grp, 20):
            continue
        used[grp] = used.get(grp, 0) + 1
        picked.append(g)
        if len(picked) >= MAX_ITEMS:
            break
    picked.sort(key=lambda g: g["rep"]["ts"], reverse=True)

    # ── 원문 발췌 요약 (번역 전, 원문 언어 기준 160~220자)
    for g in picked:
        rep = g["rep"]
        excerpt = make_excerpt(rep["summary"]) if rep["summary"] else ""
        g["summary_orig"] = excerpt
        g["has_summary"] = bool(excerpt)

    # ── 번역 대상 수집 (영문 제목 전부 + 영문 요약은 상한 30건)
    texts = []
    for g in picked:
        rep = g["rep"]
        if rep["lang"] != "en":
            continue
        texts.append(rep["title"])
    sum_added = 0
    for g in picked:
        rep = g["rep"]
        if rep["lang"] == "en" and g["has_summary"] and sum_added < 15:
            texts.append(g["summary_orig"])
            sum_added += 1
    deadline = t_start + TOTAL_BUDGET_SEC - 0.6
    trans_map = translate_texts(conn, texts, deadline) if texts else {}

    # ── 응답 아이템 조립
    out_items = []
    for g in picked:
        rep = g["rep"]
        label, score, basis, conf = classify(
            (rep["title"] or "") + " " + (rep["summary"] or ""), rep["lang"]
        )
        title_out, title_orig, translated, trans_engine = rep["title"], None, False, None
        sum_out, sum_orig, sum_translated = g["summary_orig"], None, False
        if rep["lang"] == "en":
            tv = trans_map.get(rep["title"])
            if tv:
                title_out, title_orig, translated, trans_engine = tv[0], rep["title"], True, tv[1]
            if g["has_summary"]:
                sv = trans_map.get(g["summary_orig"])
                if sv:
                    sum_out, sum_orig, sum_translated = sv[0], g["summary_orig"], True

        coins = rep.get("coins") or []
        item = {
            "id": rep["id"],
            "skey": rep["skey"],
            "source": rep["source"],
            "tier": rep["tier"],
            "group": rep["group"],
            "lang": rep["lang"],
            "tag": rep["tag"],
            "title": title_out,
            "title_orig": title_orig,
            "translated": translated,
            "trans_engine": trans_engine,
            "summary": sum_out,
            "summary_orig": sum_orig,
            "summary_translated": sum_translated,
            "has_summary": g["has_summary"],
            "label": label,
            "score": score,
            "basis": basis,
            "conf": conf,
            "importance": "일반",
            "coins": coins,
            "ts": int(rep["ts"]),
            "link": rep["link"],
            "flash": bool(rep["flash"]),
        }
        item["importance"] = importance_of(
            {"title": rep["title"], "summary": rep["summary"], "important": rep["important"],
             "group": rep["group"], "label": label, "score": score, "ts": rep["ts"]},
            now,
        )
        if g["related"]:
            item["related"] = g["related"]
        out_items.append(item)

    payload = {
        "updated_at": datetime.datetime.fromtimestamp(now, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "updated_ts": int(now),
        "counts": _compute_counts(out_items),
        "sources_status": sources_status,
        "items": out_items,
        "coins": COIN_META,
        "meta": {
            "summary_mode": "extractive",
            "classify_mode": "keyword-estimate",
            "max_items": MAX_ITEMS,
            "build_ms": int((time.time() - t_start) * 1000),
        },
    }
    return payload


def finalize(payload):
    """60건 이하 · 192KB 이하 강제."""
    payload["items"] = payload["items"][:MAX_ITEMS]

    def dumps(p):
        return json.dumps(p, ensure_ascii=False, separators=(",", ":"))

    data = dumps(payload)
    # 1차: related 축소
    if len(data.encode("utf-8")) > MAX_BYTES:
        for it in payload["items"]:
            rel = it.get("related")
            if rel and len(rel) > 2:
                it["related"] = rel[:2]
        data = dumps(payload)
    # 2차: 아래(오래된)부터 관련 기사 삭제
    if len(data.encode("utf-8")) > MAX_BYTES:
        for it in reversed(payload["items"]):
            if it.get("related"):
                it.pop("related", None)
                data = dumps(payload)
                if len(data.encode("utf-8")) <= MAX_BYTES:
                    break
    # 3차: 아래(오래된)부터 아이템 삭제
    while len(data.encode("utf-8")) > MAX_BYTES and payload["items"]:
        payload["items"].pop()
        payload["counts"] = _compute_counts(payload["items"])
        data = dumps(payload)
    return data


# ---------------------------------------------------------------------------
# 정적 스냅샷 빌드 CLI
# ---------------------------------------------------------------------------
BROWSER_LIVE_SOURCES = [
    # 실측(2026-12-27): Origin 헤더 포함 6/6회 HTTP 200 + Access-Control-Allow-Origin: *.
    # CryptoPotato도 ACAO *이지만 연속 요청 시 429(ACAO 헤더 없음)가 잦아 브라우저 직접 호출에서 제외.
    {"key": "bitcoincom", "name": "Bitcoin.com News", "url": "https://news.bitcoin.com/feed/",
     "note": "Access-Control-Allow-Origin: * — 브라우저 직접 호출 가능 (실측 6/6 200)"},
]


def _print_report(payload, out_path, raw_bytes, elapsed):
    print("=" * 72)
    print("CCL static news snapshot")
    print("  updated_at : %s" % payload.get("updated_at"))
    print("  items      : %d  counts=%s" % (len(payload["items"]), json.dumps(payload["counts"], ensure_ascii=False)))
    print("  bytes      : %d  build_ms=%s  elapsed=%.2fs" % (raw_bytes, payload["meta"].get("build_ms"), elapsed))
    print("  translated : %d  summary_translated=%d  related_total=%d" % (
        sum(1 for it in payload["items"] if it.get("translated")),
        sum(1 for it in payload["items"] if it.get("summary_translated")),
        sum(len(it.get("related") or []) for it in payload["items"]),
    ))
    print("  sources (%d):" % len(payload["sources_status"]))
    for s in payload["sources_status"]:
        print("    %-7s %-18s T%d %-5s status=%-5s %5sms lag=%-7s items=%-3s %s" % (
            s["key"], s["name"][:18], s["tier"], s["group"], s["status"], s["latency_ms"],
            ("%.1f" % s["lag_min"]) if s["lag_min"] is not None else "-", s["items"], s.get("error") or ""))
    print("  wrote      : %s" % out_path)
    print("=" * 72)


def main(argv=None):
    import argparse
    ap = argparse.ArgumentParser(description="Build CCL static news snapshot (data/news.json)")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "news.json"))
    ap.add_argument("--force", action="store_true", help="(기본 동작과 동일: TTL 캐시를 무시하고 모든 소스 재수집)")
    args = ap.parse_args(argv)

    out_path = os.path.abspath(args.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    os.makedirs(DATA_DIR, exist_ok=True)

    t0 = time.time()
    conn = db()
    try:
        payload = build_payload(conn, force=True)
        payload.setdefault("meta", {})
        payload["meta"].update({
            "generator": "ccl-static-build/1.0",
            "source_count": len(SOURCES),
            "browser_live_sources": BROWSER_LIVE_SOURCES,
        })
        data = finalize(payload)
        # finalize 뒤 payload는 잘린 상태 → 파싱해서 최종 메타 확인
        final_payload = json.loads(data)
        tmp = out_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(data)
            f.write("\n")
        os.replace(tmp, out_path)
        raw_bytes = os.path.getsize(out_path)
        _print_report(final_payload, out_path, raw_bytes, time.time() - t0)

        ok_src = sum(1 for s in final_payload["sources_status"] if s["status"] == "ok")
        # 실패해도 일부 소스만 성공하면 산출물은 유효. 0건이면 실패 코드.
        return 0 if (final_payload["items"] and ok_src >= 1) else 2
    finally:
        conn.close()


if __name__ == "__main__":
    import sys
    sys.exit(main())
