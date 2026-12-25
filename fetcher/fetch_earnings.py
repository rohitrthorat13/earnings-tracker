#!/usr/bin/env python3
"""
Hourly NSE corporate announcement fetcher & PDF parser using Pipeworx MCP.

Runs cleanly on GitHub Actions (cron: 0 * * * *) with just 1 API call/hour
(24 calls/day, safely under Pipeworx's 50/day anonymous limit; set
PIPEWORX_API_KEY secret for higher quotas).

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

PIPEWORX_URL = os.environ.get("PIPEWORX_MCP_URL", "https://gateway.pipeworx.io/nse-india/mcp")
PIPEWORX_API_KEY = os.environ.get("PIPEWORX_API_KEY", "").strip()
NSE_EQUITY_CSV_URL = os.environ.get(
    "NSE_EQUITY_CSV_URL",
    "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv",
)
MASTER_REFRESH_HOURS = 24
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

# Max age (days) to retain past events and look ahead for upcoming ones.
RETAIN_PAST_DAYS = 7
MAX_EVENTS = 600

# Keywords used to filter announcements locally (saves API calls!).
CALL_KEYWORDS = (
    "analyst",
    "investor meet",
    "con. call",
    "concall",
    "conference call",
    "earnings call",
    "audio",
    "registration link",
    "diamond pass",
)
SKIP_CALL_KEYWORDS = (
    "transcript",
    "recording",
    "audio link",
    "outcome of analyst",
    "held on",
    "summary of proceedings",
)
RESULT_INTIMATION_KEYWORDS = (
    "board meeting intimation",
    "prior intimation",
    "notice of board meeting",
    "consider and approve the unaudited financial results",
    "consider and approve financial results",
    "financial results for the quarter",
    "standalone and consolidated financial results",
    "to consider and approve",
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
    # e.g., 29 December 2026 | 4th February, 2027
    re.compile(
        r"\b(\d{1,2})(?:st|nd|rd|th)?\s+"
        r"(Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
        r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
        r"\.?,?\s+(20\d{2})\b",
        re.IGNORECASE,
    ),
    # e.g., 04/02/2027 or 04-02-2027 (DD/MM/YYYY)
    re.compile(r"\b(\d{1,2})[/-](\d{1,2})[/-](20\d{2})\b"),
]

TIME_RE = re.compile(
    r"\b(\d{1,2}[:.]\d{2})\s*(A\.?M\.?|P\.?M\.?)\s*(?:IST|to|onwards|-)?",
    re.IGNORECASE,
)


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


def call_pipeworx_announcements(date_from: str, date_to: str, limit: int = 300) -> list[dict[str, Any]]:
    """Fetch market-wide NSE announcements in a single MCP call."""
    session = requests.Session()
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if PIPEWORX_API_KEY:
        headers["X-API-Key"] = PIPEWORX_API_KEY

    init_payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "earnings-tracker-fetcher", "version": "1.0.0"},
        },
    }
    init_resp = session.post(PIPEWORX_URL, headers=headers, json=init_payload, timeout=30)
    init_resp.raise_for_status()
    sid = init_resp.headers.get("Mcp-Session-Id")
    if sid:
        headers["Mcp-Session-Id"] = sid
    headers["MCP-Protocol-Version"] = "2025-03-26"

    session.post(
        PIPEWORX_URL,
        headers=headers,
        json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        timeout=15,
    )

    call_payload = {
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "nse_announcements",
            "arguments": {
                "date_from": date_from,
                "date_to": date_to,
                "limit": limit,
            },
        },
    }
    resp = session.post(PIPEWORX_URL, headers=headers, json=call_payload, timeout=60)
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


def download_and_parse_pdf(url: str) -> tuple[str, list[str], bool]:
    """Download PDF and extract (text, embedded_uris, is_probably_scanned)."""
    if not url or not url.lower().endswith(".pdf"):
        return "", [], False
    try:
        resp = requests.get(
            url,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=25,
        )
        resp.raise_for_status()
        reader = PdfReader(io.BytesIO(resp.content))
    except Exception as exc:
        print(f"  [warn] PDF fetch/parse failed for {url}: {exc}", file=sys.stderr)
        return "", [], False

    text_parts: list[str] = []
    uris: list[str] = []
    for page in reader.pages[:6]:  # Earnings intimations & invites are 1-6 pages.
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
    # Normalize PDF line-wrapped URLs like "linkSec\nurityString=..."
    compact_text = re.sub(r"(https?://[^\s]{20,})\s*\n\s*([A-Za-z0-9_=&?%./-]+)", r"\1\2", full_text)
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
    # Prefer direct registration / DiamondPass / Zoom links.
    candidates: list[tuple[int, str]] = []
    for u in uris:
        ul = u.lower()
        if any(skip in ul for skip in ("verisign", "adobe.com", "w3.org", "purl.org", "nseindia.com", "bseindia.com", "apache.org", "wikipedia.org")):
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


def extract_event_date(text: str, filing_date_str: str) -> str | None:
    """Find the most likely upcoming event date inside PDF text."""
    try:
        filing_date = dt.date.fromisoformat(filing_date_str)
    except Exception:
        filing_date = dt.datetime.now(IST).date()

    # Ignore boilerplate "quarter ended September 30, 2026" dates by preferring dates >= filing_date.
    candidates: list[dt.date] = []
    for idx, pat in enumerate(DATE_PATTERNS):
        for m in pat.finditer(text):
            try:
                if idx == 0:
                    month = MONTH_MAP[m.group(1).lower()[:3]]
                    day = int(m.group(2))
                    year = int(m.group(3))
                elif idx == 1:
                    day = int(m.group(1))
                    month = MONTH_MAP[m.group(2).lower()[:3]]
                    year = int(m.group(3))
                else:
                    day, month, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
                d = dt.date(year, month, day)
                if filing_date <= d <= filing_date + dt.timedelta(days=120):
                    candidates.append(d)
            except Exception:
                continue
    if candidates:
        # Pick earliest valid date >= filing_date (skipping exact filing date if a future date exists).
        future = [d for d in candidates if d > filing_date]
        return (min(future) if future else min(candidates)).isoformat()
    return None


def extract_event_time(text: str) -> str | None:
    # Look for time near "will be held" / "scheduled" / "onwards" / "IST" first.
    m = TIME_RE.search(text)
    if not m:
        return None
    raw_time = m.group(1).replace(".", ":")
    ampm = m.group(2).replace(".", "").upper()
    return f"{raw_time} {ampm} IST"


def classify_announcement(ann: dict[str, Any]) -> str | None:
    """Return 'EARNINGS_CALL', 'RESULT_DATE', or None to skip."""
    cat = (ann.get("category") or "").lower()
    summary = (ann.get("summary") or "").lower()
    combined = f"{cat} {summary}"

    if "analyst" in cat or "investor meet" in cat or "con. call" in cat or any(k in summary for k in CALL_KEYWORDS):
        if any(sk in summary for sk in SKIP_CALL_KEYWORDS):
            return None
        return "EARNINGS_CALL"

    if ("board meeting" in cat and "outcome" not in cat) or any(k in summary for k in RESULT_INTIMATION_KEYWORDS):
        if "outcome" in cat:
            return None
        if any(k in combined for k in ("financial result", "unaudited", "audited", "quarter ended", "half year", "half-year", "result")):
            return "RESULT_DATE"
        return "RESULT_DATE" if "board meeting intimation" in cat else None

    return None


def load_json(path: Path, default: Any) -> Any:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            print(f"[warn] Could not read {path}: {exc}", file=sys.stderr)
    return default


def should_refresh_master(companies_data: dict[str, Any], now_ist: dt.datetime) -> bool:
    """Refresh NSE EQUITY_L.csv if missing, small (<500 rows), or older than 24 hours."""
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
        age_hours = (now_ist - last_dt).total_seconds() / 3600.0
        return age_hours >= MASTER_REFRESH_HOURS
    except Exception:
        return True


def fetch_nse_equity_master() -> dict[str, dict[str, str]]:
    """Fetch full NSE listed equity directory (~2,600+ companies) from official EQUITY_L.csv."""
    resp = requests.get(
        NSE_EQUITY_CSV_URL,
        headers={"User-Agent": "Mozilla/5.0"},
        timeout=30,
    )
    resp.raise_for_status()
    reader = csv.DictReader(io.StringIO(resp.text))
    master: dict[str, dict[str, str]] = {}
    for row in reader:
        # Strip whitespace from CSV header names (NSE sometimes pads columns).
        norm = {(k or "").strip().upper(): (v or "").strip() for k, v in row.items()}
        symbol = norm.get("SYMBOL", "").upper()
        name = norm.get("NAME OF COMPANY", "") or symbol
        if symbol:
            master[symbol] = {"symbol": symbol, "name": name}
    return master


def save_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main() -> int:
    now_ist = dt.datetime.now(IST)
    today = now_ist.date()
    date_from = (today - dt.timedelta(days=1)).isoformat()
    date_to = today.isoformat()

    print(f"[{now_ist.isoformat()}] Fetching NSE announcements {date_from} -> {date_to} ...")
    try:
        announcements = call_pipeworx_announcements(date_from, date_to, limit=300)
    except Exception as exc:
        print(f"[error] Pipeworx fetch failed: {exc}", file=sys.stderr)
        return 1

    print(f"Fetched {len(announcements)} raw announcements.")

    existing_data = load_json(EARNINGS_FILE, {"events": []})
    events_by_id: dict[str, dict[str, Any]] = {
        ev["id"]: ev for ev in existing_data.get("events", []) if ev.get("id")
    }

    companies_data = load_json(COMPANIES_FILE, {"companies": []})
    companies_by_sym: dict[str, dict[str, str]] = {
        c["symbol"]: c for c in companies_data.get("companies", []) if c.get("symbol")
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

    new_count = 0
    for ann in announcements:
        symbol = (ann.get("symbol") or "").strip().upper()
        company = (ann.get("company") or symbol).strip()
        if symbol:
            companies_by_sym[symbol] = {"symbol": symbol, "name": company}

        event_type = classify_announcement(ann)
        if not event_type:
            continue

        ann_id = str(ann.get("announcement_id") or f"{symbol}_{ann.get('date')}_{event_type}")
        if ann_id in events_by_id:
            continue

        pdf_url = ann.get("document_url")
        summary = (ann.get("summary") or "").strip()
        filing_date = ann.get("date") or today.isoformat()

        print(f"  + [{event_type}] {symbol}: parsing {pdf_url}")
        text, uris, is_scanned = download_and_parse_pdf(pdf_url or "")
        reg_url = pick_registration_url(uris)
        event_date = extract_event_date(text, filing_date)
        event_time = extract_event_time(text)
        platform = detect_platform(reg_url, f"{summary} {text[:2000]}")

        # Keep concise note for scanned PDFs without extractable links.
        notes = ""
        if reg_url is None and ("revised" in summary.lower() or "diamond" in text.lower() or is_scanned):
            notes = "Link may be inside scanned PDF — tap View PDF to inspect."
        if "revised" in summary.lower() or "revised registration" in text.lower():
            notes = "Revised registration link filing."

        events_by_id[ann_id] = {
            "id": ann_id,
            "symbol": symbol,
            "company": company,
            "isin": ann.get("isin") or "",
            "type": event_type,
            "eventDate": event_date or "",
            "eventTime": event_time or "",
            "platform": platform if event_type == "EARNINGS_CALL" else "Board Meeting",
            "registrationUrl": reg_url or "",
            "pdfUrl": pdf_url or "",
            "summary": summary,
            "notes": notes,
            "filedDate": filing_date,
            "filedTimeIst": ann.get("time_ist") or "",
        }
        new_count += 1

    # Prune old past events so the JSON stays fast and lightweight.
    cutoff = (today - dt.timedelta(days=RETAIN_PAST_DAYS)).isoformat()
    kept_events: list[dict[str, Any]] = []
    for ev in events_by_id.values():
        ref_date = ev.get("eventDate") or ev.get("filedDate") or ""
        if not ref_date or ref_date >= cutoff:
            kept_events.append(ev)

    # Sort upcoming dated events first, then newest undated filings.
    def sort_key(ev: dict[str, Any]) -> tuple[int, str, str]:
        ed = ev.get("eventDate") or ""
        if ed:
            return (0, ed, ev.get("eventTime") or "99:99")
        return (1, ev.get("filedDate") or "", "")

    kept_events.sort(key=sort_key)
    kept_events = kept_events[:MAX_EVENTS]

    earnings_payload = {
        "updatedAt": now_ist.isoformat(timespec="seconds"),
        "source": "NSE India via Pipeworx MCP",
        "refreshIntervalMinutes": 60,
        "eventCount": len(kept_events),
        "events": kept_events,
    }
    save_json(EARNINGS_FILE, earnings_payload)

    sorted_companies = sorted(companies_by_sym.values(), key=lambda c: c["symbol"])
    save_json(
        COMPANIES_FILE,
        {
            "updatedAt": now_ist.isoformat(timespec="seconds"),
            "masterUpdatedAt": master_updated_at,
            "companyCount": len(sorted_companies),
            "companies": sorted_companies,
        },
    )

    print(f"Done. Added {new_count} new events; total stored={len(kept_events)}, companies={len(sorted_companies)}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
