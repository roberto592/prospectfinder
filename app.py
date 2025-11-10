# app.py — Prospect Scraper (Streamlit) — polished with retries, normalization, parallel fetch, and contact-page crawl
# Author: You :)
# Notes:
# - Uses SerpAPI for Google results (provide key in sidebar)
# - Paginates per query; caps results per-domain
# - Normalizes URLs; filters by include/exclude; optional .com/.org gate
# - Fetches pages in parallel (configurable concurrency)
# - Extracts emails on landing URL + (optionally) top contact-like internal links
# - Adds robust HTTP timeouts + retry/backoff; content-type checks; basic obfuscation de-code
# - Caches searches & fetches during a session to cut duplicate requests

import csv
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import StringIO
from typing import Dict, Iterable, List, Sequence, Tuple
from urllib.parse import urlencode, urljoin, urlparse, urlunparse, parse_qsl

import requests
from bs4 import BeautifulSoup
import streamlit as st
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ---------------------------
# Config & constants
# ---------------------------
APP_VERSION = "0.9.2"
USER_AGENT = f"ProspectScraper/{APP_VERSION} (+contact: your-email@example.com)"
EMAIL_REGEX = re.compile(r"[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", re.I)
CONTACT_KEYWORDS = [
    "contact", "contact us", "about", "editor", "pitch", "media", "press",
    "submit", "guidelines", "write for us", "contribute"
]
DEFAULT_EXCLUDES = (
    "facebook.com,pinterest.com,linkedin.com,instagram.com,twitter.com,t.co,youtube.com,"
    "medium.com,reddit.com,quora.com"
)
DEFAULT_INCLUDES = "guest post,write for us,submit an article,contribute,editorial guidelines"
STRIP_QUERY_PARAMS = {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "gclid", "fbclid", "mc_cid", "mc_eid"}
HEADERS = {"User-Agent": USER_AGENT, "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8"}

# ---------------------------
# Utility helpers
# ---------------------------

def extract_emails(text: str) -> List[str]:
    return sorted(set(m.group(0) for m in EMAIL_REGEX.finditer(text or "")))

# light de-obfuscation like "name [at] site [dot] com"
import re as _re
OB_AT = _re.compile(r"\s*(\[|\(|\{|<)?\s*at\s*(\]|\)|\}|>)?\s*", _re.I)
OB_DOT = _re.compile(r"\s*(\[|\(|\{|<)?\s*dot\s*(\]|\)|\}|>)?\s*", _re.I)

def deobfuscate(text: str) -> str:
    if not text:
        return text
    t = text
    t = OB_AT.sub("@", t)
    t = OB_DOT.sub(".", t)
    # common variants
    t = t.replace(" (at) ", "@").replace(" [at] ", "@").replace("{at}", "@").replace("(at)", "@")
    t = t.replace(" (dot) ", ".").replace(" [dot] ", ".").replace("{dot}", ".").replace("(dot)", ".")
    return t

def extract_domain(url: str) -> str:
    try:
        netloc = urlparse(url).netloc.lower()
        parts = netloc.split(".")
        return ".".join(parts[-2:]) if len(parts) >= 2 else netloc
    except Exception:
        return ""

def domain_allowed(domain: str, allowed_tlds_only: bool) -> bool:
    if not domain:
        return False
    if allowed_tlds_only:
        return domain.endswith(".com") or domain.endswith(".org")
    return True

def parse_csv_list(s: str) -> List[str]:
    return [t.strip().lower() for t in (s or "").split(",") if t.strip()]

def normalize_url(url: str) -> str:
    # Normalize URL by stripping fragments and tracking params and resolving oddities.
    try:
        if not url:
            return url
        u = urlparse(url)
        # Strip known noisy query params
        q = [(k, v) for k, v in parse_qsl(u.query, keep_blank_values=True) if k not in STRIP_QUERY_PARAMS]
        query = urlencode(q)
        # Force lower-case scheme/host, keep path as-is
        cleaned = urlunparse((u.scheme.lower(), u.netloc.lower(), u.path, u.params, query, ""))
        return cleaned
    except Exception:
        return url

# ---------------------------
# HTTP with retry/backoff
# ---------------------------
def make_session() -> requests.Session:
    s = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        raise_on_status=False,
    )
    s.headers.update(HEADERS)
    s.mount("http://", HTTPAdapter(max_retries=retries))
    s.mount("https://", HTTPAdapter(max_retries=retries))
    return s

SESSION = make_session()

# ---------------------------
# External integrations
# ---------------------------
@st.cache_data(show_spinner=False, ttl=600)
def serpapi_search(query: str, api_key: str, num: int = 10, start: int = 0) -> List[Dict[str, str]]:
    # Google via SerpAPI: supports 'num' (<=100) and 'start' (offset)
    endpoint = "https://serpapi.com/search.json"
    r = SESSION.get(
        endpoint,
        params={
            "q": query,
            "engine": "google",
            "api_key": api_key,
            "num": max(1, min(int(num), 100)),
            "start": max(0, int(start)),
        },
        timeout=25,
    )
    r.raise_for_status()
    data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    out = []
    for item in data.get("organic_results", []) or []:
        out.append({
            "title": item.get("title", ""),
            "url": normalize_url(item.get("link", "")),
            "snippet": item.get("snippet", ""),
        })
    return out

@st.cache_data(show_spinner=False, ttl=1200)
def fetch_html(url: str) -> str:
    try:
        r = SESSION.get(url, timeout=20)
        if r.status_code >= 400:
            return ""
        ctype = r.headers.get("content-type", "").lower()
        if ("text/html" not in ctype) and ("xml" not in ctype) and ("xhtml" not in ctype):
            return ""
        # Basic size guard: keep big pages under ~2MB
        if len(r.content or b"") > 2 * 1024 * 1024:
            return ""
        return r.text
    except Exception:
        return ""

# ---------------------------
# Parsing helpers
# ---------------------------
def extract_links(soup: BeautifulSoup, base_url: str) -> List[Tuple[str, str]]:
    links: List[Tuple[str, str]] = []
    for a in soup.find_all("a", href=True):
        full = normalize_url(urljoin(base_url, a["href"]))
        txt = (a.get_text() or "").strip().lower()
        links.append((txt, full))
    return links

def find_candidate_contact_links(links: Sequence[Tuple[str, str]], max_links: int = 6) -> List[str]:
    seen, out = set(), []
    for txt, url in links:
        if any(kw in txt for kw in CONTACT_KEYWORDS):
            if url not in seen:
                out.append(url)
                seen.add(url)
        if len(out) >= max_links:
            break
    return out

def matches_include_keywords(rec: Dict[str, str], include_terms: Sequence[str]) -> bool:
    if not include_terms:
        return True
    hay = " ".join([rec.get("title", ""), rec.get("url", ""), rec.get("snippet", "")]).lower()
    return any(term in hay for term in include_terms)

def search_queries(niche: str) -> List[str]:
    b = (niche or "").strip()
    return [
        f'"write for us" {b}',
        f'"guest post" {b}',
        f'"contribute" {b}',
        f'"submit an article" {b}',
        f'"editorial guidelines" {b}',
    ]

# ---------------------------
# Streamlit UI
# ---------------------------
st.set_page_config(page_title="Prospect Scraper", page_icon="🔎", layout="wide")
st.title("🔎 Prospect Scraper — Guest Post / Write For Us")
st.caption(f"v{APP_VERSION} · Faster fetch, smarter filters, contact-page crawl, and CSV/XLSX export")

with st.sidebar:
    st.markdown("**Engine**: SerpAPI (Google)")
    serp_key = st.text_input("SERPAPI_API_KEY", type="password", help="Your SerpAPI key (not stored).")
    niche = st.text_input("Niche / Topic", value="digital marketing")

    st.markdown("### Search size")
    results_per_page = st.slider("Results per page (num)", 10, 100, 20, 10)
    pages = st.slider("Pages per query", 1, 5, 2, 1, help="Each page advances 'start' offset. Mind your SerpAPI quota.")
    delay = st.slider("Delay between requests (sec)", 0.0, 5.0, 0.5, 0.5)

    st.markdown("### Fetching & crawl")
    concurrency = st.slider("Parallel fetches", 1, 16, 6, 1, help="Higher = faster network IO; don't abuse sites.")
    crawl_contacts = st.checkbox("Crawl contact-like links for emails", value=True)
    max_contact_links = st.slider("Max contact links per URL", 1, 10, 3)

    st.markdown("---")
    st.subheader("Filters")
    excludes_str = st.text_input("Exclude domains (comma-separated)", DEFAULT_EXCLUDES)
    only_com_org = st.checkbox("Only include .com or .org", value=True)
    include_str = st.text_input(
        "Include-only keywords (comma-separated)",
        DEFAULT_INCLUDES,
        help="Must match title, URL, or snippet. Leave empty to accept all.",
    )
    max_per_domain = st.number_input(
        "Max results per domain",
        min_value=1,
        max_value=10,
        value=1,
        step=1,
        help="Set >1 if you want multiple URLs from the same site.",
    )

    st.markdown("---")
    st.subheader("Run")
    dry_run = st.checkbox("Dry-run (skip fetching pages)", value=False)
    run = st.button("Run search", type="primary")

# ---------------------------
# Core workflow
# ---------------------------
def _collect_serp_results(queries: Sequence[str], key: str, per_page: int, pages: int, delay: float) -> List[Dict[str, str]]:
    status = st.empty()
    progress = st.progress(0)
    all_results: List[Dict[str, str]] = []
    total_loops = len(queries) * pages
    loop_index = 0

    for q in queries:
        for p in range(pages):
            start = p * per_page
            status.write(f"Searching: {q} (page {p+1}/{pages}, start={start})")
            try:
                batch = serpapi_search(q, key, num=per_page, start=start)
                all_results.extend(batch)
            except Exception as e:
                st.warning(f"Search failed for '{q}' page {p+1}: {e}")
            loop_index += 1
            progress.progress(int(loop_index / max(1, total_loops) * 45))
            if delay:
                time.sleep(delay)
    status.empty()
    progress.empty()
    return all_results

def _apply_filters(all_results: Sequence[Dict[str, str]], include_terms: Sequence[str], exclude_set: Sequence[str], only_com_org: bool, max_per_domain: int) -> List[Dict[str, str]]:
    # 1) Dedupe by normalized URL
    seen_urls, deduped = set(), []
    for r in all_results:
        url = normalize_url(r.get("url", ""))
        if url and url not in seen_urls:
            seen_urls.add(url)
            rr = dict(r)
            rr["url"] = url
            deduped.append(rr)

    # 2) Apply include-only & exclude & TLD BEFORE domain-level limiting
    filtered: List[Dict[str, str]] = []
    for r in deduped:
        d = extract_domain(r["url"])
        if not d:
            continue
        if exclude_set and any(ex in d for ex in exclude_set):
            continue
        if not domain_allowed(d, only_com_org):
            continue
        if not matches_include_keywords(r, include_terms):
            continue
        filtered.append(r)

    # 3) Cap results per domain
    domain_counts: Dict[str, int] = {}
    per_domain: List[Dict[str, str]] = []
    for r in filtered:
        d = extract_domain(r["url"])
        c = domain_counts.get(d, 0)
        if c < max_per_domain:
            per_domain.append(r)
            domain_counts[d] = c + 1

    return per_domain

def _fetch_and_extract(url: str, crawl_contacts: bool, max_contact_links: int) -> Tuple[List[str], List[str]]:
    # Return (emails, contact_links) for a URL, optionally crawling contact-like links.
    html = fetch_html(url)
    emails: List[str] = []
    contacts: List[str] = []
    if html:
        # direct emails
        raw_emails = extract_emails(deobfuscate(html))
        emails.extend(raw_emails)
        soup = BeautifulSoup(html, "html.parser")
        links = extract_links(soup, url)
        contacts = find_candidate_contact_links(links, max_links=max_contact_links)

        if crawl_contacts and contacts:
            for c_url in contacts[:max_contact_links]:
                ch = fetch_html(c_url)
                if ch:
                    emails.extend(extract_emails(deobfuscate(ch)))

    # dedupe & cap output a bit
    emails = sorted(set(emails))[:10]
    contacts = list(dict.fromkeys(contacts))  # keep order, dedupe
    return (emails, contacts)

def _parallel_fetch(rows_in: Sequence[Dict[str, str]], concurrency: int, crawl_contacts: bool, max_contact_links: int, delay: float) -> List[Dict[str, str]]:
    progress = st.progress(0)
    status = st.empty()
    out_rows: List[Dict[str, str]] = []

    def worker(item: Dict[str, str]) -> Tuple[Dict[str, str], List[str], List[str]]:
        url = item["url"]
        emails, contacts = _fetch_and_extract(url, crawl_contacts, max_contact_links)
        return item, emails, contacts

    total = len(rows_in)
    completed = 0
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as ex:
        futures = {ex.submit(worker, r): r for r in rows_in}
        for fut in as_completed(futures):
            item, emails, contacts = fut.result()
            out_rows.append({
                "domain": extract_domain(item["url"]),
                "url": item["url"],
                "title": item.get("title", ""),
                "snippet": item.get("snippet", ""),
                "emails": ";".join(emails),
                "contact_links": ";".join(contacts),
            })
            completed += 1
            status.write(f"Visiting ({completed}/{total}): {item['url']}")
            progress.progress(45 + int(completed / max(1, total) * 55))
            if delay:
                time.sleep(delay)

    status.empty(); progress.empty()
    return out_rows

# ---------------------------
# Run button logic
# ---------------------------
if run:
    if not serp_key:
        st.error("Please enter your SERPAPI_API_KEY in the sidebar.")
    elif not (niche or "").strip():
        st.error("Please enter a niche.")
    else:
        include_terms = parse_csv_list(include_str)
        exclude_set = set(parse_csv_list(excludes_str))

        # 0) Build queries & search
        queries = search_queries(niche)
        all_results = _collect_serp_results(queries, serp_key, results_per_page, pages, delay)

        # 1) Filter and cap per domain
        candidates = _apply_filters(all_results, include_terms, exclude_set, only_com_org, max_per_domain)

        # 2) Fetch & extract (parallel) or skip
        if dry_run:
            rows = [{
                "domain": extract_domain(r["url"]),
                "url": r["url"],
                "title": r.get("title", ""),
                "snippet": r.get("snippet", ""),
                "emails": "",
                "contact_links": "",
            } for r in candidates]
        else:
            rows = _parallel_fetch(candidates, concurrency, crawl_contacts, max_contact_links, delay)

        # 3) Results table
        st.success(f"Done! Collected {len(rows)} prospects after filtering & pagination.")
        st.dataframe(rows, use_container_width=True)

        # 4) Export: CSV & XLSX
        csv_buf = StringIO()
        writer = csv.DictWriter(csv_buf, fieldnames=["domain", "url", "title", "snippet", "emails", "contact_links"])
        writer.writeheader(); [writer.writerow(r) for r in rows]
        st.download_button(
            "Download CSV",
            csv_buf.getvalue().encode("utf-8"),
            file_name="prospects.csv",
            mime="text/csv",
            use_container_width=True,
        )

        try:
            import pandas as pd, io
            xls_buf = io.BytesIO()
            pd.DataFrame(rows).to_excel(xls_buf, index=False)
            st.download_button(
                "Download XLSX",
                xls_buf.getvalue(),
                file_name="prospects.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )
        except Exception:
            st.info("Install pandas to enable XLSX export: pip install pandas openpyxl")

# ---------------------------
# Footer / tips
# ---------------------------
st.markdown(
    '''
---
**Tips**
- Use *Parallel fetches* to speed up extraction, but be polite (increase Delay if needed).
- Keep *Pages per query* modest to avoid SerpAPI quota burn.
- Enable *Crawl contact-like links* to catch emails that only appear on contact/press pages.
- If you see lots of irrelevant matches, tighten *Include-only keywords* or increase *Max results per domain* for breadth.
'''
)
