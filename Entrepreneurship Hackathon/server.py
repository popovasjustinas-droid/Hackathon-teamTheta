"""Serve Hype Checker with live SEC EDGAR and Bluesky data."""
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import parse_qs, quote, unquote, urlencode, urlsplit
from urllib.request import Request, urlopen

PAGE = Path(__file__).with_name("index.html")
BLUESKY = "https://api.bsky.app/xrpc/app.bsky.feed."
SEC_AGENT = os.getenv("SEC_USER_AGENT", "Hype Checker local demo local-demo@example.com")
SEC_LOCK = Lock()
last_sec_request = 0.0
COMPANY_ALIASES = {"GOOGLE": "GOOGL", "ALPHABET": "GOOGL", "FACEBOOK": "META"}
SEARCH_QUERY = re.compile(r"[\w .&'’,-]{1,80}")
COMPANY_SUFFIXES = {"INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY",
                    "LTD", "LIMITED", "PLC", "GROUP", "HOLDINGS"}
REVENUE_CLAIM = re.compile(
    r"(?im)^(?:in the latest quarter,? )?(?:quarterly )?revenue "
    r"(grew|rose|increased|fell|declined|decreased) (?:by )?(\d+(?:\.\d+)?)%"
    r" (?:year[- ]over[- ]year|yoy)[.!]?$"
)
METRICS = {
    "Revenue": ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet"),
    "Net income": ("NetIncomeLoss", "ProfitLoss"),
    "Cash and equivalents": ("CashAndCashEquivalentsAtCarryingValue",),
}


def get_json(url):
    global last_sec_request
    is_sec = urlsplit(url).hostname in {"www.sec.gov", "data.sec.gov"}
    if is_sec:
        with SEC_LOCK:
            time.sleep(max(0, 0.12 - (time.monotonic() - last_sec_request)))
            last_sec_request = time.monotonic()
    agent = SEC_AGENT if is_sec else "HypeChecker/1.0"
    with urlopen(Request(url, headers={"User-Agent": agent, "Accept": "application/json"}), timeout=8) as response:
        return json.load(response)


@lru_cache(maxsize=2)
def ticker_directory(day):
    data = get_json("https://www.sec.gov/files/company_tickers.json")
    return {entry["ticker"]: entry for entry in data.values()}


def normalize_name(name):
    words = re.findall(r"[^\W_]+", name.upper())
    while len(words) > 1 and words[-1] in COMPANY_SUFFIXES:
        words.pop()
    return " ".join(words)


def find_company(query, directory):
    ticker = query.upper()
    if ticker in directory:
        return ticker, []

    name = normalize_name(query)
    matches = {}

    def add_match(company, score):
        cik = company["cik_str"]
        if cik not in matches or score > matches[cik][0]:
            matches[cik] = (score, company)

    for alias, ticker in COMPANY_ALIASES.items():
        if ticker in directory:
            score = 1 if name == alias else SequenceMatcher(None, name, alias).ratio()
            add_match(directory[ticker], score)
    for company in directory.values():
        candidate = normalize_name(company["title"])
        score = 1 if name == candidate else SequenceMatcher(None, name, candidate).ratio()
        if score < 0.8 and len(name) >= 4 and candidate.startswith(name + " "):
            score = 0.8
        add_match(company, score)

    ranked = sorted(matches.values(), key=lambda item: (-item[0], item[1]["ticker"]))
    if not ranked:
        return None, []
    best, company = ranked[0]
    runner_up = ranked[1][0] if len(ranked) > 1 else 0
    if best == 1 and runner_up < 1 or len(name) >= 4 and best >= 0.83 and best - runner_up >= 0.06:
        return company["ticker"], []
    choices = [
        {"ticker": entry["ticker"], "name": entry["title"]}
        for score, entry in ranked[:5] if len(name) >= 3 and score >= max(0.7, best - 0.13)
    ]
    return None, choices


def recent_financials(cik):
    data = get_json(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json")
    facts = data.get("facts", {}).get("us-gaap", {})
    results = []
    for label, tags in METRICS.items():
        candidates = []
        for tag in tags:
            for currency, entries in facts.get(tag, {}).get("units", {}).items():
                if not re.fullmatch(r"[A-Z]{3}", currency):
                    continue
                filings = [
                    row for row in entries if row.get("form") in {"10-Q", "10-K", "10-Q/A", "10-K/A"}
                    and row.get("accn") and row.get("filed")
                ]
                periodic = [
                    row for row in filings if (
                        label == "Cash and equivalents" and "start" not in row
                        or label != "Cash and equivalents" and "start" in row
                        and 75 <= (datetime.fromisoformat(row["end"]) - datetime.fromisoformat(row["start"])).days <= 105
                    )
                ]
                if not periodic:
                    continue
                latest = max(periodic, key=lambda row: (row["end"], row["filed"]))
                previous = [
                    row for row in periodic if 350 <= (
                        datetime.fromisoformat(latest["end"]) - datetime.fromisoformat(row["end"])
                    ).days <= 380
                ]
                prior = max(previous, key=lambda row: row["filed"]) if previous else None
                change = ((latest["val"] - prior["val"]) / prior["val"] * 100
                          if prior and prior["val"] > 0 else None)
                accession = latest["accn"]
                candidates.append({
                    "label": label, "value": latest["val"], "currency": currency,
                    "end": latest["end"], "filed": latest["filed"], "yoy": change,
                    "source": f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace('-', '')}/{accession}-index.htm",
                })
        if candidates:
            results.append(max(candidates, key=lambda item: (item["end"], item["filed"])))
    return results


def bluesky(endpoint, **params):
    return get_json(BLUESKY + endpoint + "?" + urlencode(params))


def engagement(post):
    return sum(post.get(field, 0) for field in ("likeCount", "repostCount", "replyCount"))


def thread_replies(post):
    try:
        thread = bluesky("getPostThread", uri=post["uri"], depth=1, parentHeight=0)["thread"]
        available = [item["post"] for item in thread.get("replies", []) if "post" in item]
        return sorted(available, key=lambda item: item.get("likeCount", 0), reverse=True)[:10], True
    except (OSError, ValueError, KeyError):
        return [], False


def social_sample(ticker, name):
    since = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    short_name = re.sub(r"[.,]?\s+(?:inc\.?|corp(?:oration)?\.?|ltd\.?|plc|co\.)$", "", name, flags=re.I)
    posts = {}
    successful = 0
    queries = tuple(dict.fromkeys((f"${ticker}", short_name)))
    for query in queries:
        try:
            response = bluesky("searchPosts", q=query, sort="top", since=since, limit=100)
        except (OSError, ValueError):
            continue
        successful += 1
        for post in response.get("posts", []):
            body = post.get("record", {}).get("text", "")
            cashtag = re.search(rf"\${re.escape(ticker)}(?![\w.-])", body, re.I)
            name_match = re.search(rf"(?<!\w){re.escape(short_name)}(?!\w)", body, re.I)
            if (cashtag or name_match) and not post.get("record", {}).get("reply"):
                posts[post["uri"]] = post
    ranked = sorted(posts.values(), key=engagement, reverse=True)[:50]
    with ThreadPoolExecutor(max_workers=8) as pool:
        threads = list(pool.map(thread_replies, ranked))
    replies = {reply["uri"]: reply for items, _ in threads for reply in items}
    return ranked, list(replies.values()), successful > 0, successful < len(queries) or any(not ok for _, ok in threads)


def assess(metrics, posts, replies):
    revenue = next((item for item in metrics if item["label"] == "Revenue"), None)
    if not revenue or revenue["yoy"] is None or (
        datetime.now(timezone.utc).date() - datetime.fromisoformat(revenue["end"]).date()
    ).days > 120:
        return "Insufficient evidence", "A comparable reported quarter was unavailable.", []

    claims = {}
    for post in posts + replies:
        record = post.get("record", {})
        if record.get("createdAt", "")[:10] < revenue["filed"]:
            continue
        for match in REVENUE_CLAIM.finditer(record.get("text", "")):
            direction, amount = match.groups()
            change = float(amount) * (-1 if direction in {"fell", "declined", "decreased"} else 1)
            claims.setdefault(change, {}).setdefault(post["author"]["did"], post)
    if not claims:
        return "Insufficient evidence", "No sampled post or reply stated a quarterly year-over-year revenue percentage that this check could compare with the filing.", []

    claim, authors = max(claims.items(), key=lambda entry: (len(entry[1]), entry[0]))
    verdict = "Revenue claim supported" if abs(claim - revenue["yoy"]) <= 1 else "Revenue claim differs from filing"
    evidence = list(authors.values())[:3]
    summary = (
        f"The most repeated comparable claim put quarterly revenue growth at {claim:+g}%. "
        f"EDGAR shows {revenue['yoy']:+.1f}% year over year for the quarter ended {revenue['end']}."
    )
    return verdict, summary, [{
        "text": post["record"]["text"],
        "url": "https://bsky.app/profile/" + quote(post["author"]["did"], safe=":") + "/post/"
               + quote(post["uri"].rsplit("/", 1)[-1], safe=""),
    } for post in evidence]


@lru_cache(maxsize=128)
def analyze(ticker, cache_bucket):
    company = ticker_directory(cache_bucket // 96).get(ticker)
    if not company:
        return None
    with ThreadPoolExecutor(max_workers=2) as pool:
        financial_task = pool.submit(recent_financials, company["cik_str"])
        social_task = pool.submit(social_sample, ticker, company["title"])
        try:
            metrics = financial_task.result()
            sec_available = True
        except (OSError, ValueError):
            metrics, sec_available = [], False
        posts, replies, social_available, partial = social_task.result()
    if social_available:
        verdict, summary, evidence = assess(metrics, posts, replies)
    else:
        verdict, summary, evidence = "Insufficient evidence", "Bluesky posts could not be retrieved for this check.", []
    return {
        "ticker": ticker, "name": company["title"], "metrics": metrics,
        "secAvailable": sec_available, "socialAvailable": social_available, "partial": partial,
        "posts": len(posts), "replies": len(replies), "verdict": verdict,
        "summary": summary, "evidence": evidence,
    }


class Handler(BaseHTTPRequestHandler):
    def send_content(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status, data):
        self.send_content(status, "application/json; charset=utf-8", json.dumps(data).encode())

    def do_GET(self):
        request = urlsplit(self.path)
        path = request.path
        if path in {"/", "/index.html"}:
            self.send_content(200, "text/html; charset=utf-8", PAGE.read_bytes())
            return
        if path == "/api/analyze":
            query = parse_qs(request.query).get("q", [""])[0]
        elif path.startswith("/api/analyze/"):
            query = unquote(path.removeprefix("/api/analyze/"))
        else:
            self.send_json(404, {"error": "Page not found."})
            return
        query = query.strip().lstrip("$").strip()
        if not SEARCH_QUERY.fullmatch(query):
            self.send_json(404, {"error": "Enter a company name or stock ticker."})
            return
        try:
            bucket = int(datetime.now(timezone.utc).timestamp()) // 900
            ticker, choices = find_company(query, ticker_directory(bucket // 96))
            if ticker is None:
                self.send_json(404, {
                    "error": "Choose a company below." if choices else "No close match was found in the SEC directory.",
                    "choices": choices,
                })
                return
            report = analyze(ticker, bucket)
        except (OSError, ValueError):
            self.send_json(502, {"error": "The data source is temporarily unavailable. Try again shortly."})
            return
        if report is None:
            self.send_json(404, {"error": f"{ticker} was not found in the SEC ticker directory."})
            return
        self.send_json(200, report)


if __name__ == "__main__":
    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "8000"))
    with ThreadingHTTPServer((host, port), Handler) as server:
        print(f"Hype Checker is listening on {host}:{server.server_port}", flush=True)
        server.serve_forever()
