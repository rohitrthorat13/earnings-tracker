#!/usr/bin/env python3
"""
Hourly NSE corporate announcement fetcher, event-calendar merger & PDF parser.

Sources:
  1. Pipeworx NSE MCP (`nse_announcements`) — 1 API call/hour on normal days
     (auto-splits into single-day calls only if near the 300-row cap, or when
     LOOKBACK_DAYS > 1 / BACKFILL_WATCHLIST=1 is triggered manually).
  2. NSE Event Calendar (`api/event-calendar`) — best-effort 60-day lookahead
     for announced financial result dates (non-fatal if blocked by Akamai).
  3. NSE EQUITY_L.csv — full listed equity directory refreshed every 24h.

Outputs:
  data/earnings.json   Rolling upcoming result dates + earnings call intimations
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

MASTER_REFRESH_HOURS = 24
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

RETAIN_PAST_DAYS = 7
MAX_EVENTS = 1500
PIPEWORX_LIMIT = 300

SYMBOL_ALIASES = {
    "HCLT": "HCLTECH",
}

CALL_KEYWORDS = (
    "analyst",
    "investor meet",
    "con. call",
    "concall",
    "conference call",
    "earnings call",
    "results call",
    "registration link",
    "diamond pass",
    "diamondpass",
)

# NOTE: Deliberately excludes generic "held on" (which matches "to be held on ...").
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

SKIP_RESULT_KEYWORDS = (
    "outcome",
    "newspaper",
    "publication of",
    "trading window",
    "integrated filing",
    "corrigendum to financial results",
    "statement of deviation",
)

QUARTERLY_CALL_KEYWORDS = (
    "earnings call",
    "earnings conference",
    "results call",
    "financial result",
    "q1", "q2", "q3", "q4",
    "h1", "h2",
    "fy26", "fy27", "fy28",
    "quarter ended",
    "quarter ending",
    "nine months",
    "half year",
    "half-year",
    "diamondpass",
    "diamond pass",
    "choruscall",
    "zoom.us/webinar",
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

EVENT_CTX_RE = re.compile(
    r"(?:will\s+be\s+held|to\s+be\s+held|scheduled\s+(?:to\s+be\s+held\s+)?on|"
    r"board\s+meeting\s+(?:is\s+)?(?:scheduled\s+)?on|conference\s+call\s+on|"
    r"earnings\s+call\s+on|call\s+will\s+be\s+held)\b",
    re.IGNORECASE,
)

TIME_RE = re.compile(
    r"\b(\d{1,2}[:.]\d{2})\s*(A\.?M\.?|P\.?M\.?)\s*(?:IST|to|onwards|\-)?",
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
                "clientInfo": {"name": "earnings-tracker-fetcher", "version": "2.0.0"},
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
    Catches early intimations like TCS / HCLTECH even if filed weeks ago.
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


def extract_event_date(text: str, filing_date_str: str, summary: str = "") -> str | None:
    """
    Find the most likely upcoming event date in summary + PDF text,
    ignoring boilerplate like 'quarter / nine months ending December 31, 2026'.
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

            before = corpus[max(0, m.start() - 90):m.start()]
            if QUARTER_END_CTX_RE.search(before):
                continue

            # Rank dates preceded by explicit scheduling verbs highest.
            if EVENT_CTX_RE.search(before):
                priority = 0 if d > filing_date else 1
            else:
                priority = 2 if d > filing_date else 3

            scored.append((priority, d))

    if not scored:
        return None
    scored.sort(key=lambda pair: (pair[0], pair[1]))
    return scored[0][1].isoformat()


def extract_event_time(text: str, summary: str = "") -> str | None:
    for blob in (summary, text):
        m = TIME_RE.search(blob or "")
        if m:
            raw_time = m.group(1).replace(".", ":")
            ampm = m.group(2).replace(".", "").upper()
            return f"{raw_time} {ampm} IST"
    return None


def classify_announcement(ann: dict[str, Any]) -> list[str]:
    """Return list containing 'EARNINGS_CALL' and/or 'RESULT_DATE' (supports combined filings)."""
    cat = (ann.get("category") or "").lower()
    summary = (ann.get("summary") or "").lower()
    combined = f"{cat} {summary}"
    types: list[str] = []

    is_call = (
        any(k in cat for k in ("analyst", "investor meet", "con. call"))
        or any(k in summary for k in CALL_KEYWORDS)
    )
    if is_call and not any(sk in combined for sk in SKIP_CALL_KEYWORDS):
        types.append("EARNINGS_CALL")

    is_bm_intimation = (
        "board meeting" in cat
        or any(k in summary for k in RESULT_INTIMATION_KEYWORDS)
    )
    has_result_words = any(k in combined for k in RESULT_CONTEXT_KEYWORDS)
    if is_bm_intimation and not any(sk in combined for sk in SKIP_RESULT_KEYWORDS):
        if has_result_words or "board meeting intimation" in cat:
            types.append("RESULT_DATE")

    return types


def is_quarterly_earnings_call(summary: str, text: str, reg_url: str | None) -> bool:
    """Distinguish quarterly results calls from routine 1-on-1 broker meetings."""
    hay = f"{summary} {text[:2500]} {reg_url or ''}".lower()
    if any(k in hay for k in QUARTERLY_CALL_KEYWORDS):
        return True
    if "1-on-1" in hay or "one-on-one" in hay or "one on one" in hay:
        return False
    return bool(reg_url)


def is_false_positive_existing(ev: dict[str, Any]) -> bool:
    """Clean out previously stored newspaper ads or outcome rows from older versions."""
    if ev.get("type") == "RESULT_DATE":
        hay = f"{ev.get('summary', '')} {ev.get('notes', '')} {ev.get('pdfUrl', '')}".lower()
        if any(k in hay for k in ("newspaper", "publication of", "bm_outcome", "outcome filing")):
            return True
    return False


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


def should_refresh_master(companies_data: dict[str, Any], now_ist: d
