#!/usr/bin/env python3
"""
Hourly NSE corporate announcement fetcher, event-calendar merger & PDF parser.

Strictly tracks ONLY:
  1. Upcoming Result Dates (Board Meeting intimations for financial results + NSE Event Calendar)
  2. Quarterly / Financial Results Earnings Calls (including calls bundled inside Board Meeting PDFs)
  3. Acquisition / M&A related investor conference calls

Everything else (routine 1-on-1 / group investor meetings, broker conferences,
plant visits, pure trading-window notices, transcripts, recordings, outcomes,
newspaper publications, etc.) is ignored and pruned automatically.

Outputs:
  data/earnings.json   Rolling upcoming result dates + earnings/acquisition calls
  data/companies.json  Cumulative searchable NSE company directory
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

import requests
from pypdf import PdfReader

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
EARNINGS_FILE = DATA_DIR / "earnings.json"
COMPANIES_FILE = DATA_DIR / "companies.json"
WATCHLIST_FILE = DATA_DIR / "watchlist.json"

PIPEWORX_URL = os.environ.get("PIPEWORX_MCP_URL", "https://gateway.pipeworx.io/nse-india/mcp")
PIPEWORX_API_KEY = os.environ.get("PIPEWORX_API_KEY", "").strip()
NSE_EQUITY_CSV_URL = os.environ.get(
    "NSE_EQUITY_CSV_URL",
    "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv",
)
LOOKBACK_DAYS = max(0, int(os.environ.get("LOOKBACK_DAYS", "1") or "1"))
BACKFILL_WATCHLIST = os.environ.get("BACKFILL_WATCHLIST", "0").strip().lower() in ("1", "true", "yes")
WATCHLIST_BACKFILL_DAYS = max(7, int(os.environ.get("WATCHLIST_BACKFILL_DAYS", "30") or "30"))
ENABLE_NSE_EVENT_CALENDAR = os.environ.get("ENABLE_NSE_EVENT_CALENDAR", "1").strip().lower() in ("1", "true", "yes")

# Event-calendar enrichment: fetches per-symbol filings for upcoming Event Calendar
# companies that do not yet have an official Board Meeting / Call PDF.
# Defaults to 1 call/hour on anonymous quota (keeps total <= 48 calls/day),
# or up to 15 calls during manual backfill / when PIPEWORX_API_KEY is configured.
_default_enrich_limit = 15 if (PIPEWORX_API_KEY or LOOKBACK_DAYS > 1) else 1
EVCAL_ENRICH_MAX_CALLS = max(0, int(os.environ.get("EVCAL_ENRICH_MAX_CALLS", str(_default_enrich_limit)) or "0"))
EVCAL_ENRICH_LOOKBACK_DAYS = max(7, int(os.environ.get("EVCAL_ENRICH_LOOKBACK_DAYS", "21") or "21"))
EVCAL_RECHECK_HOURS = 24
EXTRA_SYMBOLS = [
    s.strip().upper()
    for s in os.environ.get("EXTRA_SYMBOLS", "").split(",")
    if s.strip()
]

MASTER_REFRESH_HOURS = 24
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

RETAIN_PAST_DAYS = 7
MAX_EVENTS = 1500
PIPEWORX_LIMIT = 300

SYMBOL_ALIASES = {
    "HCLT": "HCLTECH",
}

# Stage-1 pre-PDF candidates for calls (narrowed strictly in Stage-2 after parsing PDF).
CALL_CANDIDATE_KEYWORDS = (
    "analyst",
    "investor meet",
    "investor call",
    "con. call",
    "concall",
    "conference call",
    "earnings call",
    "results call",
    "registration link",
    "diamond pass",
    "diamondpass",
)

# Always skip post-event filings & non-call disclosures.
SKIP_CALL_KEYWORDS = (
    "transcript",
    "recording",
    "audio link",
    "audio recording",
    "video recording",
    "outcome of analyst",
    "was held on",
    "were held on",
    "already held on",
    "summary of proceedings",
    "presentation submitted",
    "investor presentation",
    "earnings presentation",
)

# Routine non-result meeting signals (used to reject 1-on-1 / broker meets).
ROUTINE_MEET_KEYWORDS = (
    "1-on-1",
    "1 on 1",
    "one-on-one",
    "one on one",
    "non-deal roadshow",
    "non deal roadshow",
    "plant visit",
    "site visit",
    "factory visit",
    "broker conference",
    "institutional investor conference",
    "annual investor conference",
    "investor day",
    "analyst day",
    "capital markets day",
    "physical meeting",
    "in-person meeting",
    "group meeting",
)

# Stage-2 strict signals for Quarterly / Financial Results Earnings Calls.
QUARTERLY_CALL_PATTERNS = (
    re.compile(r"\bearnings?\s+(?:conference\s+|con[\.\s]*)?call\b", re.IGNORECASE),
    re.compile(r"\bearning\s*call\b", re.IGNORECASE),
    re.compile(r"\bresults?\s+(?:conference\s+|con[\.\s]*)?call\b", re.IGNORECASE),
    re.compile(r"\bpost[\s\-]*results?\s+(?:conference\s+|con[\.\s]*)?call\b", re.IGNORECASE),
    re.compile(r"\bfinancial\s+results?\b", re.IGNORECASE),
    re.compile(r"\bun-?audited\s+(?:standalone|consolidated|financial)\b", re.IGNORECASE),
    re.compile(r"\baudited\s+(?:standalone|consolidated|financial)\s+results?\b", re.IGNORECASE),
    re.compile(r"\b(?:q[1-4]|h[1-2])\s*(?:fy\s*\d{2,4}|\d{2,4})?\s*(?:earnings?|results?|financial|performance|concall|conference\s+call)\b", re.IGNORECASE),
    re.compile(r"\b(?:quarter|half[\s\-]*year|nine\s+months?|year)\s+(?:ended|ending)\b", re.IGNORECASE),
    re.compile(r"\bdiscuss\s+(?:the\s+)?(?:financial\s+performance|operational\s+and\s+financial|quarterly\s+performance)\b", re.IGNORECASE),
)

# Stage-2 strict signals for Acquisition / M&A related calls.
ACQUISITION_CALL_PATTERNS = (
    re.compile(r"\bacquisition\b", re.IGNORECASE),
    re.compile(r"\bacquir(?:e|ing|ed)\b", re.IGNORECASE),
    re.compile(r"\bmerger\b", re.IGNORECASE),
    re.compile(r"\bdemerger\b", re.IGNORECASE),
    re.compile(r"\bamalgamation\b", re.IGNORECASE),
    re.compile(r"\bscheme\s+of\s+arrangement\b", re.IGNORECASE),
    re.compile(r"\bdivestment\b", re.IGNORECASE),
    re.compile(r"\bslump\s+sale\b", re.IGNORECASE),
    re.compile(r"\bbuyout\b", re.IGNORECASE),
    re.compile(r"\bstake\s+(?:purchase|sale|acquisition)\b", re.IGNORECASE),
    re.compile(r"\bstrategic\s+(?:acquisition|investment|transaction)\b", re.IGNORECASE),
    re.compile(r"\bbusiness\s+transfer\b", re.IGNORECASE),
    re.compile(r"\btakeover\b", re.IGNORECASE),
    re.compile(r"\bm\s*&\s*a\b", re.IGNORECASE),
)

# Must confirm a filing is actually an investor/analyst call (not a plain board meeting or M&A press release).
CALL_CONFIRM_RE = re.compile(
    r"\b(conference\s+call|con[\.\s]*call|concall|investor\s+call|analyst\s+call|"
    r"earnings?\s+(?:conference\s+)?call|results?\s+(?:conference\s+)?call|"
    r"webinar|dial[\s\-]*in|diamond\s*pass|choruscall|zoom\.us|pre[\s\-]*registration)\b",
    re.IGNORECASE,
)

RESULT_INTIMATION_KEYWORDS = (
    "board meeting intimation",
    "prior intimation",
    "notice of board meeting",
    "intimation of board meeting",
    "board meeting to be held",
    "meeting of the board of directors",
    "consider and approve",
)

RESULT_CONTEXT_KEYWORDS = (
    "financial result",
    "un-audited",
    "unaudited",
    "audited",
    "quarterly result",
    "half yearly result",
    "half-yearly result",
    "annual result",
)

# NOTE: "trading window" is handled conditionally in classify_announcement_candidates()
# so combined Board Meeting + Trading Window filings (like LTTS) are NOT dropped.
SKIP_RESULT_KEYWORDS = (
    "outcome",
    "newspaper",
    "publication of",
    "integrated filing",
    "corrigendum to financial results",
    "statement of deviation",
)

URL_RE = re.compile(r"https?://[^\s\)\]>\"',;]+", re.IGNORECASE)
REGISTRATION_DOMAINS = (
    "services.choruscall.in",
    "choruscall.com",
    "choruscall.in",
    "zoom.us/webinar",
    "zoom.us/meeting",
    "teams.microsoft.com",
    "webex.com",
    "register",
    "diamondpass",
    "meet.google.com",
    "gotomeeting.com",
    "c-meeting.com",
    "ccube.com",
    "attendee",
    "events.teams",
)

MONTH_MAP = {
    "jan": 1, "january": 1,
    "feb": 2, "february": 2,
    "mar": 3, "march": 3,
    "apr": 4, "april": 4,
    "may": 5,
    "jun": 6, "june": 6,
    "jul": 7, "july": 7,
    "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10,
    "nov": 11, "november": 11,
    "dec": 12, "december": 12,
}

DATE_PATTERNS = [
    # e.g., February 04, 2027 | Dec 29, 2026 | December 29th, 2026
    re.compile(
        r"\b(Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
        r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
        r"\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(20\d{2})\b",
        re.IGNORECASE,
    ),
    # e.g., 29 December 2026 | 12-Jan-2027 | 4th February, 2027
    re.compile(
        r"\b(\d{1,2})(?:st|nd|rd|th)?[\s\-]+"
        r"(Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
        r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
        r"\.?,?[\s\-]+(20\d{2})\b",
        re.IGNORECASE,
    ),
    # e.g., 04/02/2027 | 04-02-2027 | 12.01.2027 (DD/MM/YYYY)
    re.compile(r"\b(\d{1,2})[/.\-](\d{1,2})[/.\-](20\d{2})\b"),
]

QUARTER_END_CTX_RE = re.compile(
    r"(?:quarter|half[\s\-]*year|nine\s+months?|period|financial\s+year|year)\s+"
    r"(?:ended|ending)\s+(?:on\s+)?$",
    re.IGNORECASE,
)

# Ignore trading-window closure ranges like "trading window shall remain closed from January 1, 2027 till January 21, 2027"
TRADING_WINDOW_CTX_RE = re.compile(
    r"(?:trading\s+window[\s\S]{0,120}?(?:closed|closure|commencing|from|w\.?e\.?f\.?|till|until|upto|up\s+to|re-?open)\s*(?:from|on|w\.?e\.?f\.?)?\s*$|"
    r"(?:remain\s+closed|closed\s+from|closure\s+from)\s*(?:w\.?e\.?f\.?)?\s*$)",
    re.IGNORECASE,
)

EVENT_CTX_RE = re.compile(
    r"(?:will\s+be\s+held|to\s+be\s+held|scheduled\s+(?:to\s+be\s+held\s+)?on|"
    r"board\s+meeting\s+(?:is\s+)?(?:scheduled\s+)?on|conference\s+call\s+(?:is\s+scheduled\s+)?on|"
    r"earnings\s+call\s+on|call\s+will\s+be\s+held|host\s+(?:an?\s+)?(?:earnings\s+)?(?:conference\s+)?call\s+on)\b",
    re.IGNORECASE,
)

CALL_DATE_CTX_RE = re.compile(
    r"(?:earnings?\s+(?:conference\s+)?call|conference\s+call|con[\.\s]*call|concall|webinar|investor\s+call|analyst\s+call)",
    re.IGNORECASE,
)

RESULT_DATE_CTX_RE = re.compile(
    r"(?:board\s+meeting|meeting\s+of\s+the\s+board|board\s+of\s+directors)",
    re.IGNORECASE,
)

TIME_12H_RE = re.compile(
    r"\b(\d{1,2})[:.](\d{2})\s*(A\.?M\.?|P\.?M\.?)\s*(?:IST|to|onwards|\-)?",
    re.IGNORECASE,
)

# Matches 24-hour Indian filing formats: "18:15 hrs IST", "18.15 hours", "16:00 IST"
TIME_24H_RE = re.compile(
    r"\b([01]?\d|2[0-3])[:.]([0-5]\d)\s*(?:hrs?\.?|hours?)\s*(?:\(?IST\)?)?|\b(1[3-9]|2[0-3])[:.]([0-5]\d)\s*(?:\(?IST\)?)",
    re.IGNORECASE,
)

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}


def normalize_symbol(raw: str) -> str:
    sym = (raw or "").strip().upper()
    return SYMBOL_ALIASES.get(sym, sym)


def parse_sse_json(text: str) -> dict[str, Any]:
    """Parse Streamable HTTP SSE or plain JSON MCP response."""
    text = text.strip()
    if text.startswith("{"):
        return json.loads(text)
    last_data = None
    for line in text.splitlines():
        if line.startswith("data:"):
            payload = line[5:].strip()
            if payload:
                last_data = json.loads(payload)
    if last_data is None:
        raise ValueError(f"Could not parse MCP response: {text[:300]}")
    return last_data


class PipeworxClient:
    """Reusable MCP HTTP session to minimize handshake overhead during multi-call runs."""

    def __init__(self, url: str, api_key: str = "") -> None:
        self.url = url
        self.session = requests.Session()
        self.headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if api_key:
            self.headers["X-API-Key"] = api_key
        self._req_id = 1
        self._initialized = False

    def initialize(self) -> None:
        if self._initialized:
            return
        init_payload = {
            "jsonrpc": "2.0",
            "id": self._req_id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "earnings-tracker-fetcher", "version": "2.2.0"},
            },
        }
        self._req_id += 1
        resp = self.session.post(self.url, headers=self.headers, json=init_payload, timeout=30)
        resp.raise_for_status()
        sid = resp.headers.get("Mcp-Session-Id")
        if sid:
            self.headers["Mcp-Session-Id"] = sid
        self.headers["MCP-Protocol-Version"] = "2025-03-26"

        self.session.post(
            self.url,
            headers=self.headers,
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
            timeout=15,
        )
        self._initialized = True

    def fetch_announcements(
        self,
        date_from: str,
        date_to: str,
        limit: int = PIPEWORX_LIMIT,
        symbol: str | None = None,
    ) -> list[dict[str, Any]]:
        self.initialize()
        args: dict[str, Any] = {
            "date_from": date_from,
            "date_to": date_to,
            "limit": limit,
        }
        if symbol:
            args["symbol"] = symbol

        call_payload = {
            "jsonrpc": "2.0",
            "id": self._req_id,
            "method": "tools/call",
            "params": {
                "name": "nse_announcements",
                "arguments": args,
            },
        }
        self._req_id += 1
        resp = self.session.post(self.url, headers=self.headers, json=call_payload, timeout=60)
        resp.raise_for_status()
        parsed = parse_sse_json(resp.text)

        if "error" in parsed:
            raise RuntimeError(f"Pipeworx error: {parsed['error']}")

        result = parsed.get("result", {})
        if result.get("structuredContent"):
            return result["structuredContent"].get("announcements", [])
        content = result.get("content", [])
        if content and content[0].get("type") == "text":
            inner = json.loads(content[0]["text"])
            return inner.get("announcements", [])
        return []


def fetch_nse_event_calendar(
    today: dt.date,
    companies_by_sym: dict[str, dict[str, str]],
    days_ahead: int = 60,
) -> list[dict[str, Any]]:
    """
    Best-effort fetch of NSE's official upcoming Event Calendar (Board Meetings for Results).
    Catches early intimations like TCS / HCLTECH / LTTS even if filed weeks ago.
    Returns [] gracefully if NSE Akamai blocks the runner IP.
    """
    s = requests.Session()
    s.headers.update(BROWSER_HEADERS)
    s.headers.update({
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-event-calendar",
    })
    try:
        s.get(
            "https://www.nseindia.com/companies-listing/corporate-filings-event-calendar",
            timeout=20,
        )
        resp = s.get(
            "https://www.nseindia.com/api/event-calendar",
            params={
                "index": "equities",
                "from_date": today.strftime("%d-%m-%Y"),
                "to_date": (today + dt.timedelta(days=days_ahead)).strftime("%d-%m-%Y"),
            },
            timeout=25,
        )
        resp.raise_for_status()
        rows = resp.json()
        if not isinstance(rows, list):
            return []
    except Exception as exc:
        print(f"  [warn] NSE event-calendar fetch skipped (non-fatal): {exc}", file=sys.stderr)
        return []

    events: list[dict[str, Any]] = []
    for row in rows:
        purpose = (row.get("purpose") or "").strip()
        bm_desc = (row.get("bm_desc") or "").strip()
        combined = f"{purpose} {bm_desc}".lower()
        if not any(k in combined for k in RESULT_CONTEXT_KEYWORDS) and "result" not in purpose.lower():
            continue

        sym = normalize_symbol(row.get("symbol") or "")
        raw_date = (row.get("date") or "").strip()
        iso_date = ""
        for fmt in ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                iso_date = dt.datetime.strptime(raw_date, fmt).date().isoformat()
                break
            except ValueError:
                continue

        if not sym or not iso_date:
            continue

        company = (row.get("company") or companies_by_sym.get(sym, {}).get("name") or sym).strip()
        events.append({
            "id": f"evcal_{sym}_{iso_date}_RESULT_DATE",
            "symbol": sym,
            "company": company,
            "isin": "",
            "type": "RESULT_DATE",
            "callKind": "",
            "isQuarterlyCall": False,
            "eventDate": iso_date,
            "eventTime": "",
            "platform": "Board Meeting",
            "registrationUrl": "",
            "pdfUrl": "",
            "summary": bm_desc or purpose or "Board Meeting to consider Financial Results",
            "notes": "From NSE Event Calendar (official filing PDF may be attached separately).",
            "filedDate": today.isoformat(),
            "filedTimeIst": "",
        })
    return events


def download_and_parse_pdf(url: str) -> tuple[str, list[str], bool]:
    """Download PDF and extract (text, embedded_uris, is_probably_scanned)."""
    if not url or not url.lower().endswith(".pdf"):
        return "", [], False
    try:
        resp = requests.get(
            url,
            headers={**BROWSER_HEADERS, "Accept": "application/pdf,*/*"},
            timeout=25,
        )
        resp.raise_for_status()
        reader = PdfReader(io.BytesIO(resp.content))
    except Exception as exc:
        print(f"  [warn] PDF fetch/parse failed for {url}: {exc}", file=sys.stderr)
        return "", [], False

    text_parts: list[str] = []
    uris: list[str] = []
    for page in reader.pages[:6]:
        try:
            text_parts.append(page.extract_text() or "")
        except Exception:
            pass
        try:
            annots = page.get("/Annots") or []
            for annot_ref in annots:
                annot = annot_ref.get_object()
                action = annot.get("/A")
                if action and action.get("/URI"):
                    uris.append(str(action.get("/URI")))
        except Exception:
            pass

    full_text = "\n".join(text_parts)
    compact_text = re.sub(
        r"(https?://[^\s]{20,})\s*\n\s*([A-Za-z0-9_=&?%./-]+)",
        r"\1\2",
        full_text,
    )
    for m in URL_RE.findall(compact_text):
        cleaned = m.rstrip(".,;:)")
        if cleaned not in uris:
            uris.append(cleaned)

    is_scanned = len(full_text.strip()) < 80
    return full_text, uris, is_scanned


def detect_platform(url: str | None, text: str) -> str:
    hay = f"{url or ''} {text}".lower()
    if "choruscall" in hay or "diamondpass" in hay or "diamond pass" in hay:
        return "DiamondPass"
    if "zoom.us" in hay or "zoom webinar" in hay:
        return "Zoom"
    if "teams.microsoft" in hay or "microsoft teams" in hay:
        return "Teams"
    if "webex" in hay:
        return "Webex"
    if "dial in" in hay or "dial-in" in hay or "universal dial" in hay:
        return "Dial-in"
    if url:
        return "Web Link"
    return "Schedule"


def pick_registration_url(uris: list[str]) -> str | None:
    candidates: list[tuple[int, str]] = []
    for u in uris:
        ul = u.lower()
        if any(
            skip in ul
            for skip in (
                "verisign", "adobe.com", "w3.org", "purl.org",
                "nseindia.com", "bseindia.com", "apache.org", "wikipedia.org",
            )
        ):
            continue
        if "diamondpass" in ul or "services.choruscall" in ul:
            candidates.append((0, u))
        elif "zoom.us/webinar" in ul or "zoom.us/meeting" in ul:
            candidates.append((1, u))
        elif any(dom in ul for dom in REGISTRATION_DOMAINS):
            candidates.append((2, u))
    if not candidates:
        return None
    candidates.sort(key=lambda pair: pair[0])
    return candidates[0][1]


def extract_event_date(
    text: str,
    filing_date_str: str,
    summary: str = "",
    prefer_kind: str = "",
) -> str | None:
    """
    Find the most likely upcoming event date in summary + PDF text,
    ignoring quarter-end boilerplate ('quarter ending December 31, 2026')
    and trading-window closure ranges ('trading window closed from January 1, 2027').
    When prefer_kind is 'EARNINGS_CALL' or 'RESULT_DATE', boosts dates appearing
    near the corresponding section in combined PDFs.
    """
    try:
        filing_date = dt.date.fromisoformat(filing_date_str)
    except Exception:
        filing_date = dt.datetime.now(IST).date()

    corpus = f"{summary}\n{text}"
    scored: list[tuple[int, dt.date]] = []

    for idx, pat in enumerate(DATE_PATTERNS):
        for m in pat.finditer(corpus):
            try:
                if idx == 0:
                    month = MONTH_MAP[m.group(1).lower()[:3]]
                    day, year = int(m.group(2)), int(m.group(3))
                elif idx == 1:
                    day = int(m.group(1))
                    month = MONTH_MAP[m.group(2).lower()[:3]]
                    year = int(m.group(3))
                else:
                    day, month, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
                d = dt.date(year, month, day)
            except Exception:
                continue

            if not (filing_date <= d <= filing_date + dt.timedelta(days=120)):
                continue

            before = corpus[max(0, m.start() - 140):m.start()]
            window = corpus[max(0, m.start() - 160):min(len(corpus), m.end() + 80)]

            if QUARTER_END_CTX_RE.search(before):
                continue
            if TRADING_WINDOW_CTX_RE.search(before):
                continue

            has_event_verb = bool(EVENT_CTX_RE.search(before))
            if prefer_kind == "EARNINGS_CALL" and CALL_DATE_CTX_RE.search(window):
                priority = 0 if d > filing_date else 1
            elif prefer_kind == "RESULT_DATE" and RESULT_DATE_CTX_RE.search(window):
                priority = 0 if d > filing_date else 1
            elif has_event_verb:
                priority = 2 if d > filing_date else 3
            else:
                priority = 4 if d > filing_date else 5

            scored.append((priority, d))

    if not scored:
        return None
    scored.sort(key=lambda pair: (pair[0], pair[1]))
    return scored[0][1].isoformat()


def _format_12h_ist(hour_24: int, minute: int) -> str:
    ampm = "AM" if hour_24 < 12 else "PM"
    h12 = hour_24 % 12
    if h12 == 0:
        h12 = 12
    return f"{h12:02d}:{minute:02d} {ampm} IST"


def extract_event_time(text: str, summary: str = "") -> str | None:
    """
    Extract event time in normalized 'HH:MM AM/PM IST' format.
    Supports both 12-hour ('6:15 PM IST') and 24-hour ('18:15 hrs IST') Indian filing formats.
    Prioritizes times appearing near call/schedule context in combined PDFs.
    """
    corpus = f"{summary}\n{text}"
    matches: list[tuple[int, str]] = []

    for m in TIME_12H_RE.finditer(corpus):
        hour = int(m.group(1))
        minute = int(m.group(2))
        if not (1 <= hour <= 12 and 0 <= minute <= 59):
            continue
        ampm = m.group(3).replace(".", "").upper()
        h24 = (hour % 12) + (12 if ampm == "PM" else 0)
        ctx = corpus[max(0, m.start() - 160):min(len(corpus), m.end() + 80)]
        prio = 0 if CALL_DATE_CTX_RE.search(ctx) else 1
        matches.append((prio, _format_12h_ist(h24, minute)))

    for m in TIME_24H_RE.finditer(corpus):
        h_str = m.group(1) if m.group(1) is not None else m.group(3)
        m_str = m.group(2) if m.group(2) is not None else m.group(4)
        hour = int(h_str)
        minute = int(m_str)
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            continue
        ctx = corpus[max(0, m.start() - 160):min(len(corpus), m.end() + 80)]
        prio = 0 if CALL_DATE_CTX_RE.search(ctx) else 1
        matches.append((prio, _format_12h_ist(hour, minute)))

    if not matches:
        return None
    matches.sort(key=lambda pair: pair[0])
    return matches[0][1]


def classify_announcement_candidates(ann: dict[str, Any]) -> list[str]:
    """
    Stage-1 pre-PDF candidate filter.
    Returns candidate event types ('EARNINGS_CALL' and/or 'RESULT_DATE').
    Note: Combined Board Meeting + Trading Window filings (e.g. LTTS) are KEPT,
    while standalone Trading Window Closure notices are skipped.
    """
    cat = (ann.get("category") or "").lower()
    summary = (ann.get("summary") or "").lower()
    combined = f"{cat} {summary}"
    types: list[str] = []

    is_call_candidate = (
        any(k in cat for k in ("analyst", "investor meet", "con. call"))
        or any(k in summary for k in CALL_CANDIDATE_KEYWORDS)
    )
    if is_call_candidate and not any(sk in combined for sk in SKIP_CALL_KEYWORDS):
        has_routine = any(rk in summary for rk in ROUTINE_MEET_KEYWORDS)
        has_special = (
            any(p.search(summary) for p in QUARTERLY_CALL_PATTERNS)
            or any(p.search(summary) for p in ACQUISITION_CALL_PATTERNS)
        )
        if not (has_routine and not has_special):
            types.append("EARNINGS_CALL")

    is_bm_intimation = (
        "board meeting" in cat
        or any(k in summary for k in RESULT_INTIMATION_KEYWORDS)
    )
    has_result_words = any(k in combined for k in RESULT_CONTEXT_KEYWORDS)

    # Reject pure Trading Window notices (even if worded "prior intimation of trading window closure
    # for financial results"), while ALLOWING combined Board Meeting + Trading Window filings (like LTTS).
    mentions_board_meeting = "board meeting" in combined or "meeting of the board" in combined
    is_pure_trading_window = "trading window" in combined and not mentions_board_meeting

    if (
        is_bm_intimation
        and not is_pure_trading_window
        and not any(sk in combined for sk in SKIP_RESULT_KEYWORDS)
    ):
        if has_result_words or "board meeting intimation" in cat or "board meeting" in cat:
            types.append("RESULT_DATE")

    return types


def classify_call_kind(
    summary: str,
    text: str,
    pdf_url: str,
    reg_url: str | None,
    is_scanned: bool = False,
    from_board_meeting_pdf: bool = False,
) -> str | None:
    """
    Stage-2 strict post-PDF gatekeeper for call filings.
    Returns:
      - 'QUARTERLY'   -> Quarterly / H1 / FY financial results earnings call
      - 'ACQUISITION' -> Acquisition / merger / demerger / M&A investor call
      - None          -> Routine 1-on-1 / broker meet / plain board meeting (IGNORE)
    """
    filename = (pdf_url or "").rsplit("/", 1)[-1]
    filename_clean = re.sub(r"[_\-]+", " ", filename)
    body = text[:5000]
    hay = f"{summary}\n{filename_clean}\n{body}"
    hay_lower = hay.lower()

    if any(sk in f"{summary} {filename_clean}".lower() for sk in SKIP_CALL_KEYWORDS):
        return None
    if re.search(r"\b(transcript\s+of|audio\s+recording\s+of|video\s+recording\s+of)\b", body[:1200], re.IGNORECASE):
        return None

    has_quarterly = any(p.search(hay) for p in QUARTERLY_CALL_PATTERNS) or (
        "earningcall" in filename.lower() or "earningscall" in filename.lower() or "resultscall" in filename.lower()
    )
    has_acquisition = any(p.search(hay) for p in ACQUISITION_CALL_PATTERNS)
    has_call_confirm = bool(reg_url) or bool(CALL_CONFIRM_RE.search(hay))

    # When scanning a Board Meeting PDF for a bundled call, REQUIRE explicit call confirmation
    # (so plain Board Meeting intimations without any call section are not misclassified as calls).
    if from_board_meeting_pdf and not has_call_confirm:
        return None

    # 1. Quarterly / financial results earnings call
    if has_quarterly:
        is_routine_only = any(rk in hay_lower for rk in ROUTINE_MEET_KEYWORDS) and not has_call_confirm
        if not is_routine_only:
            return "QUARTERLY"

    # 2. Acquisition / M&A call
    if has_acquisition and has_call_confirm:
        return "ACQUISITION"

    # 3. Scanned-PDF fallback: keep ONLY if direct public webinar/DiamondPass link exists
    if is_scanned and reg_url:
        reg_lower = reg_url.lower()
        is_public_call_link = any(d in reg_lower for d in ("diamondpass", "choruscall", "zoom.us/webinar"))
        if is_public_call_link and not any(rk in f"{summary} {filename_clean}".lower() for rk in ROUTINE_MEET_KEYWORDS):
            return "ACQUISITION" if has_acquisition else "QUARTERLY"

    return None


def is_false_positive_existing(ev: dict[str, Any]) -> bool:
    """
    Prune previously stored records that no longer match the strict policy:
      - Newspaper ads / board meeting outcomes under RESULT_DATE
      - Routine non-result investor meetings under EARNINGS_CALL
    """
    ev_type = ev.get("type")
    if ev_type == "RESULT_DATE":
        hay = f"{ev.get('summary', '')} {ev.get('notes', '')} {ev.get('pdfUrl', '')}".lower()
        if any(k in hay for k in ("newspaper", "publication of", "bm_outcome", "outcome filing")):
            return True
        return False

    if ev_type == "EARNINGS_CALL":
        existing_kind = (ev.get("callKind") or "").upper()
        if existing_kind in ("QUARTERLY", "ACQUISITION"):
            return False
        inferred = classify_call_kind(
            summary=ev.get("summary") or "",
            text=ev.get("notes") or "",
            pdf_url=ev.get("pdfUrl") or "",
            reg_url=ev.get("registrationUrl") or None,
            is_scanned=False,
        )
        if inferred is None:
            return True
        ev["callKind"] = inferred
        ev["isQuarterlyCall"] = inferred == "QUARTERLY"
        return False

    return True


def load_json(path: Path, default: Any) -> Any:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            print(f"[warn] Could not read {path}: {exc}", file=sys.stderr)
    return default


def save_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp_path, path)


def should_refresh_master(companies_data: dict[str, Any], now_ist: dt.datetime) -> bool:
    count = len(companies_data.get("companies", []))
    if count < 500:
        return True
    last_raw = companies_data.get("masterUpdatedAt") or ""
    if not last_raw:
        return True
    try:
        last_dt = dt.datetime.fromisoformat(last_raw)
        if last_dt.tzinfo is None:
            last_dt = last_dt.replace(tzinfo=IST)
        return (now_ist - last_dt).total_seconds() / 3600.0 >= MASTER_REFRESH_HOURS
    except Exception:
        return True


def fetch_nse_equity_master() -> dict[str, dict[str, str]]:
    resp = requests.get(NSE_EQUITY_CSV_URL, headers=BROWSER_HEADERS, timeout=30)
    resp.raise_for_status()
    reader = csv.DictReader(io.StringIO(resp.text))
    master: dict[str, dict[str, str]] = {}
    for row in reader:
        norm = {(k or "").strip().upper(): (v or "").strip() for k, v in row.items()}
        symbol = normalize_symbol(norm.get("SYMBOL", ""))
        name = norm.get("NAME OF COMPANY", "") or symbol
        if symbol:
            master[symbol] = {"symbol": symbol, "name": name}
    return master


def time_sort_minutes(t: str) -> int:
    m = TIME_12H_RE.search(t or "")
    if not m:
        return 9999
    h = int(m.group(1)) % 12
    mins = int(m.group(2))
    if m.group(3).replace(".", "").upper() == "PM":
        h += 12
    return h * 60 + mins


def _needs_evcal_recheck(ev: dict[str, Any], now_ist: dt.datetime) -> bool:
    last_raw = ev.get("enrichedAt") or ""
    if not last_raw:
        return True
    try:
        last_dt = dt.datetime.fromisoformat(last_raw)
        if last_dt.tzinfo is None:
            last_dt = last_dt.replace(tzinfo=IST)
        return (now_ist - last_dt).total_seconds() / 3600.0 >= EVCAL_RECHECK_HOURS
    except Exception:
        return True


def collect_announcements(client: PipeworxClient, today: dt.date) -> list[dict[str, Any]]:
    """
    Normal hourly mode (LOOKBACK_DAYS <= 1):
      - Makes 1 single call for [yesterday, today] (stays well under 50/day free cap).
      - If >= 280 rows return (peak earnings season), auto-splits into separate daily calls.
    Backfill mode (LOOKBACK_DAYS > 1):
      - Fetches day-by-day with a short pause so one failed day never aborts the whole run.
    Optional watchlist / EXTRA_SYMBOLS backfill:
      - Queries last WATCHLIST_BACKFILL_DAYS per symbol.
    """
    collected: list[dict[str, Any]] = []
    seen_ann_ids: set[str] = set()

    def add_batch(items: list[dict[str, Any]]) -> None:
        for item in items:
            key = str(
                item.get("announcement_id")
                or f"{item.get('symbol')}_{item.get('date')}_{item.get('document_url')}"
            )
            if key not in seen_ann_ids:
                seen_ann_ids.add(key)
                collected.append(item)

    if LOOKBACK_DAYS <= 1:
        d_from = (today - dt.timedelta(days=LOOKBACK_DAYS)).isoformat()
        d_to = today.isoformat()
        print(f"Fetching Pipeworx announcements {d_from} -> {d_to} (limit={PIPEWORX_LIMIT}) ...")
        batch = client.fetch_announcements(d_from, d_to, limit=PIPEWORX_LIMIT)
        add_batch(batch)
        if len(batch) >= 280 and LOOKBACK_DAYS == 1:
            print("  High volume detected (>=280 rows); splitting into separate daily queries ...")
            time.sleep(1.5)
            for day_iso in (d_from, d_to):
                try:
                    add_batch(client.fetch_announcements(day_iso, day_iso, limit=PIPEWORX_LIMIT))
                except Exception as exc:
                    print(f"  [warn] Split fetch failed for {day_iso}: {exc}", file=sys.stderr)
                time.sleep(1.5)
    else:
        print(f"Backfill mode: fetching {LOOKBACK_DAYS + 1} day(s) day-by-day ...")
        for offset in range(LOOKBACK_DAYS, -1, -1):
            day_iso = (today - dt.timedelta(days=offset)).isoformat()
            try:
                batch = client.fetch_announcements(day_iso, day_iso, limit=PIPEWORX_LIMIT)
                print(f"  {day_iso}: {len(batch)} announcement(s)")
                add_batch(batch)
            except Exception as exc:
                print(f"  [warn] Skipped {day_iso} due to error: {exc}", file=sys.stderr)
            time.sleep(1.5)

    per_symbol_targets: list[str] = []
    if BACKFILL_WATCHLIST:
        wl_data = load_json(WATCHLIST_FILE, {"symbols": []})
        per_symbol_targets.extend(normalize_symbol(s) for s in wl_data.get("symbols", []) if s)
    if EXTRA_SYMBOLS:
        per_symbol_targets.extend(normalize_symbol(s) for s in EXTRA_SYMBOLS if s)

    unique_targets = list(dict.fromkeys(per_symbol_targets))
    if unique_targets:
        wl_from = (today - dt.timedelta(days=WATCHLIST_BACKFILL_DAYS)).isoformat()
        wl_to = today.isoformat()
        print(f"Per-symbol backfill ({wl_from} -> {wl_to}) for {len(unique_targets)} symbol(s) ...")
        for sym in unique_targets:
            try:
                batch = client.fetch_announcements(wl_from, wl_to, limit=50, symbol=sym)
                print(f"  {sym}: {len(batch)} announcement(s)")
                add_batch(batch)
            except Exception as exc:
                print(f"  [warn] Per-symbol backfill failed for {sym}: {exc}", file=sys.stderr)
            time.sleep(1.5)

    return collected


def process_announcements(
    announcements: list[dict[str, Any]],
    today_iso: str,
    events_by_id: dict[str, dict[str, Any]],
    existing_pdf_keys: set[tuple[str, str, str]],
    existing_result_dates: set[tuple[str, str]],
    companies_by_sym: dict[str, dict[str, str]],
    pdf_cache: dict[str, tuple[str, list[str], bool]],
) -> tuple[int, int]:
    """
    Parse candidate announcements, download PDFs, and emit RESULT_DATE and/or EARNINGS_CALL records.
    Crucially, every RESULT_DATE Board Meeting PDF is also inspected for an embedded Earnings Call
    (catches combined filings like LTTS where NSE's summary only says 'Board Meeting').
    """
    new_count = 0
    ignored_meets = 0

    for ann in announcements:
        symbol = normalize_symbol(ann.get("symbol") or "")
        company = (ann.get("company") or symbol).strip()
        if symbol:
            companies_by_sym[symbol] = {"symbol": symbol, "name": company}

        event_types = classify_announcement_candidates(ann)
        if not event_types:
            continue

        base_ann_id = str(ann.get("announcement_id") or f"{symbol}_{ann.get('date')}")
        pdf_url = (ann.get("document_url") or "").strip()
        summary = (ann.get("summary") or "").strip()
        filing_date = ann.get("date") or today_iso

        def ensure_pdf() -> tuple[str, list[str], bool]:
            if pdf_url not in pdf_cache:
                pdf_cache[pdf_url] = download_and_parse_pdf(pdf_url)
            return pdf_cache[pdf_url]

        def already_stored(ev_type: str) -> bool:
            ev_id = f"{base_ann_id}_{ev_type}"
            return (
                ev_id in events_by_id
                or (base_ann_id in events_by_id and events_by_id[base_ann_id].get("type") == ev_type)
                or (bool(pdf_url) and (symbol, ev_type, pdf_url) in existing_pdf_keys)
            )

        def emit_record(
            ev_type: str,
            call_kind: str,
            text: str,
            uris: list[str],
            is_scanned: bool,
        ) -> None:
            nonlocal new_count
            ev_id = f"{base_ann_id}_{ev_type}"
            reg_url = pick_registration_url(uris) if ev_type == "EARNINGS_CALL" else None
            event_date = extract_event_date(text, filing_date, summary=summary, prefer_kind=ev_type)
            event_time = extract_event_time(text, summary=summary) if ev_type == "EARNINGS_CALL" else None
            platform = (
                detect_platform(reg_url, f"{summary} {text[:2500]}")
                if ev_type == "EARNINGS_CALL"
                else "Board Meeting"
            )

            note_parts: list[str] = []
            if ev_type == "EARNINGS_CALL":
                if "revised" in summary.lower() or "revised registration" in text.lower():
                    note_parts.append("Revised registration link filing.")
                if reg_url is None and ("diamond" in text.lower() or is_scanned):
                    note_parts.append("Link may be inside scanned PDF — tap PDF to inspect.")

            if ev_type == "RESULT_DATE" and event_date:
                evcal_placeholder_id = f"evcal_{symbol}_{event_date}_RESULT_DATE"
                events_by_id.pop(evcal_placeholder_id, None)
                existing_result_dates.add((symbol, event_date))

            print(f"  + [{ev_type}{f':{call_kind}' if call_kind else ''}] {symbol} ({event_date or 'TBA'}): {pdf_url}")

            events_by_id[ev_id] = {
                "id": ev_id,
                "symbol": symbol,
                "company": company,
                "isin": ann.get("isin") or "",
                "type": ev_type,
                "callKind": call_kind,
                "isQuarterlyCall": call_kind == "QUARTERLY",
                "eventDate": event_date or "",
                "eventTime": event_time or "",
                "platform": platform,
                "registrationUrl": reg_url or "",
                "pdfUrl": pdf_url,
                "summary": summary,
                "notes": " ".join(note_parts),
                "filedDate": filing_date,
                "filedTimeIst": ann.get("time_ist") or "",
            }
            if pdf_url:
                existing_pdf_keys.add((symbol, ev_type, pdf_url))
            new_count += 1

        # 1. Process explicit RESULT_DATE candidate (and inspect its PDF for any bundled Earnings Call)
        if "RESULT_DATE" in event_types:
            need_res = not already_stored("RESULT_DATE")
            need_bundled_call = "EARNINGS_CALL" not in event_types and not already_stored("EARNINGS_CALL")
            if need_res or need_bundled_call:
                text, uris, is_scanned = ensure_pdf()
                if need_res:
                    emit_record("RESULT_DATE", "", text, uris, is_scanned)
                if need_bundled_call and (text or uris):
                    reg_url = pick_registration_url(uris)
                    bundled_kind = classify_call_kind(
                        summary=summary,
                        text=text,
                        pdf_url=pdf_url,
                        reg_url=reg_url,
                        is_scanned=is_scanned,
                        from_board_meeting_pdf=True,
                    )
                    if bundled_kind:
                        emit_record("EARNINGS_CALL", bundled_kind, text, uris, is_scanned)

        # 2. Process explicit EARNINGS_CALL candidate
        if "EARNINGS_CALL" in event_types and not already_stored("EARNINGS_CALL"):
            text, uris, is_scanned = ensure_pdf()
            reg_url = pick_registration_url(uris)
            call_kind = classify_call_kind(
                summary=summary,
                text=text,
                pdf_url=pdf_url,
                reg_url=reg_url,
                is_scanned=is_scanned,
                from_board_meeting_pdf=False,
            )
            if call_kind:
                emit_record("EARNINGS_CALL", call_kind, text, uris, is_scanned)
            else:
                ignored_meets += 1

    return new_count, ignored_meets


def main() -> int:
    now_ist = dt.datetime.now(IST)
    today = now_ist.date()
    today_iso = today.isoformat()

    print(f"[{now_ist.isoformat()}] Starting Earnings Tracker sync ...")
    client = PipeworxClient(PIPEWORX_URL, PIPEWORX_API_KEY)

    try:
        announcements = collect_announcements(client, today)
    except Exception as exc:
        print(f"[error] Pipeworx fetch failed: {exc}", file=sys.stderr)
        return 1

    print(f"Fetched {len(announcements)} unique raw announcement(s).")

    existing_data = load_json(EARNINGS_FILE, {"events": []})
    events_by_id: dict[str, dict[str, Any]] = {}
    existing_pdf_keys: set[tuple[str, str, str]] = set()
    existing_result_dates: set[tuple[str, str]] = set()
    pruned_existing = 0

    for ev in existing_data.get("events", []):
        if not ev.get("id") or is_false_positive_existing(ev):
            pruned_existing += 1
            continue
        ev["symbol"] = normalize_symbol(ev.get("symbol", ""))
        events_by_id[ev["id"]] = ev
        if ev.get("pdfUrl"):
            existing_pdf_keys.add((ev["symbol"], ev["type"], ev["pdfUrl"]))
        if ev.get("type") == "RESULT_DATE" and ev.get("eventDate") and ev.get("pdfUrl"):
            existing_result_dates.add((ev["symbol"], ev["eventDate"]))

    if pruned_existing:
        print(f"Pruned {pruned_existing} non-result / routine investor meeting record(s) from existing feed.")

    companies_data = load_json(COMPANIES_FILE, {"companies": []})
    companies_by_sym: dict[str, dict[str, str]] = {
        normalize_symbol(c["symbol"]): {"symbol": normalize_symbol(c["symbol"]), "name": c["name"]}
        for c in companies_data.get("companies", [])
        if c.get("symbol")
    }
    master_updated_at = companies_data.get("masterUpdatedAt") or ""

    if should_refresh_master(companies_data, now_ist):
        print(f"Refreshing full NSE equity directory from {NSE_EQUITY_CSV_URL} ...")
        try:
            master = fetch_nse_equity_master()
            if master:
                companies_by_sym.update(master)
                master_updated_at = now_ist.isoformat(timespec="seconds")
                print(f"  Loaded {len(master)} listed equities from NSE master CSV.")
        except Exception as exc:
            print(f"  [warn] NSE master CSV refresh failed (keeping existing list): {exc}", file=sys.stderr)

    pdf_cache: dict[str, tuple[str, list[str], bool]] = {}
    new_count, ignored_meets = process_announcements(
        announcements=announcements,
        today_iso=today_iso,
        events_by_id=events_by_id,
        existing_pdf_keys=existing_pdf_keys,
        existing_result_dates=existing_result_dates,
        companies_by_sym=companies_by_sym,
        pdf_cache=pdf_cache,
    )

    # Merge upcoming 60-day NSE Event Calendar result dates (catches early intimations like TCS/HCLTECH/LTTS).
    evcal_added = 0
    if ENABLE_NSE_EVENT_CALENDAR:
        for ev in fetch_nse_event_calendar(today, companies_by_sym, days_ahead=60):
            if (ev["symbol"], ev["eventDate"]) in existing_result_dates:
                continue
            if ev["id"] not in events_by_id:
                events_by_id[ev["id"]] = ev
                evcal_added += 1
        if evcal_added:
            print(f"Merged {evcal_added} upcoming result date(s) from NSE Event Calendar.")

    # Auto-enrich upcoming Event Calendar placeholders that lack an official PDF / Call schedule.
    # This bypasses the 300-row market-wide daily cap for busy days (like LTTS's Dec 23 morning filing).
    enriched_count = 0
    if EVCAL_ENRICH_MAX_CALLS > 0:
        evcal_placeholders = [
            ev for ev in events_by_id.values()
            if ev.get("id", "").startswith("evcal_")
            and not ev.get("pdfUrl")
            and (ev.get("eventDate") or "") >= today_iso
            and _needs_evcal_recheck(ev, now_ist)
        ]
        # Soonest result dates get enriched first
        evcal_placeholders.sort(key=lambda e: (e.get("eventDate") or "9999-99-99", e.get("symbol") or ""))

        if evcal_placeholders:
            enrich_from = (today - dt.timedelta(days=EVCAL_ENRICH_LOOKBACK_DAYS)).isoformat()
            targets = evcal_placeholders[:EVCAL_ENRICH_MAX_CALLS]
            print(
                f"Enriching {len(targets)} of {len(evcal_placeholders)} Event Calendar company(ies) "
                f"via per-symbol Pipeworx lookup ({enrich_from} -> {today_iso}) ..."
            )
            enrich_anns: list[dict[str, Any]] = []
            for ev in targets:
                sym = ev["symbol"]
                ev["enrichedAt"] = now_ist.isoformat(timespec="seconds")
                try:
                    batch = client.fetch_announcements(enrich_from, today_iso, limit=25, symbol=sym)
                    print(f"  [enrich] {sym}: {len(batch)} announcement(s)")
                    enrich_anns.extend(batch)
                except Exception as exc:
                    print(f"  [warn] Enrichment lookup failed for {sym}: {exc}", file=sys.stderr)
                time.sleep(1.5)

            if enrich_anns:
                added_e, ignored_e = process_announcements(
                    announcements=enrich_anns,
                    today_iso=today_iso,
                    events_by_id=events_by_id,
                    existing_pdf_keys=existing_pdf_keys,
                    existing_result_dates=existing_result_dates,
                    companies_by_sym=companies_by_sym,
                    pdf_cache=pdf_cache,
                )
                enriched_count += added_e
                new_count += added_e
                ignored_meets += ignored_e

    # Prune old past events while protecting upcoming events from truncation.
    cutoff = (today - dt.timedelta(days=RETAIN_PAST_DAYS)).isoformat()
    kept_events: list[dict[str, Any]] = []
    for ev in events_by_id.values():
        ref_date = ev.get("eventDate") or ev.get("filedDate") or ""
        if not ref_date or ref_date >= cutoff:
            kept_events.append(ev)

    # Sort priority: (0) Upcoming dated events soonest first, (1) Undated newest first, (2) Past recent events.
    def sort_key(ev: dict[str, Any]) -> tuple[int, str, int]:
        ed = ev.get("eventDate") or ""
        if ed and ed >= today_iso:
            return (0, ed, time_sort_minutes(ev.get("eventTime") or ""))
        if not ed:
            return (1, ev.get("filedDate") or "", 0)
        return (2, ed, time_sort_minutes(ev.get("eventTime") or ""))

    kept_events.sort(key=sort_key)
    kept_events = kept_events[:MAX_EVENTS]

    earnings_payload = {
        "updatedAt": now_ist.isoformat(timespec="seconds"),
        "source": "NSE India (Pipeworx MCP + Event Calendar)",
        "refreshIntervalMinutes": 60,
        "eventCount": len(kept_events),
        "events": kept_events,
    }
    save_json_atomic(EARNINGS_FILE, earnings_payload)

    sorted_companies = sorted(companies_by_sym.values(), key=lambda c: c["symbol"])
    save_json_atomic(
        COMPANIES_FILE,
        {
            "updatedAt": now_ist.isoformat(timespec="seconds"),
            "masterUpdatedAt": master_updated_at,
            "companyCount": len(sorted_companies),
            "companies": sorted_companies,
        },
    )

    print(
        f"Done. Added {new_count} filing(s) (incl. {enriched_count} enriched) + {evcal_added} calendar date(s), "
        f"ignored {ignored_meets} routine meet(s); total stored={len(kept_events)}, "
        f"companies={len(sorted_companies)}."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
