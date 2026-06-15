#!/usr/bin/env python3
"""
채용 공고 회사 이메일 수집기 (사람인 + 잡코리아 + 원티드)
- 사람인/잡코리아/원티드에서 키워드별 최근 공고 검색
- 공고 ID 기준 중복 체크, 같은 회사 30일 쿨다운
- 회사명 정규화로 중복 방지 강화
- 이메일 도메인 기준 중복 + 오매칭 방지
- 회사 공식 사이트에서 공개 이메일 수집 (리다이렉트 추적)
- CSV 출력 (이메일 있는 회사만)
"""

import argparse
import requests
from bs4 import BeautifulSoup
import sqlite3
import csv
import re
import time
import os
import logging
import threading
from datetime import datetime, timedelta
from urllib.parse import urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = logging.getLogger("scraper")

# ── 설정 ──
KEYWORDS = [
    "경영지원", "경리", "총무", "비서",
    "과제비 관리", "정부지원사업 관리", "연구비 관리", "인사"
]

COMPANY_COOLDOWN_DAYS = 30

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scraper_history.db")
OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/120.0.0.0 Safari/537.36",
    "Accept-Language": "ko-KR,ko;q=0.9",
}

EMAIL_PATTERN = re.compile(
    r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}"
)

# ── 쓰레기 이메일 필터 ──
IGNORE_EMAIL_DOMAINS = {
    "example.com", "example.org", "test.com", "email.com",
    "sentry.io", "wixpress.com", "sentry-next.wixpress.com", "w3.org",
    "yourdomain.com", "yourwebsite.com", "yoursite.com",
    "domain.com", "company.com", "your-domain.com", "website.com",
}

IGNORE_EMAILS_EXACT = {
    "hosting@gabia.com", "mail@example.org",
    "info@yourdomain.com", "info@yourwebsite.com",
    "admin@example.com", "user@example.com",
    "you@website.com", "mytory@gmail.com",
    "highlight@sedaily.com", "greenremodeling@kalis.or.kr",
    "enquiry@jejudreamtower.com",
}

IGNORE_EMAIL_PREFIXES = [
    "noreply@", "no-reply@", "no_reply@",
    "postmaster@", "mailer-daemon@",
    "hosting@gabia", "webmaster@gabia",
]

IGNORE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico", ".css", ".js"}

FREE_EMAIL_DOMAINS = {
    "gmail.com", "naver.com", "daum.net", "hanmail.net",
    "nate.com", "kakao.com", "hotmail.com", "outlook.com",
    "yahoo.com", "yahoo.co.kr", "live.com", "msn.com",
    "icloud.com", "me.com", "mac.com",
    "protonmail.com", "proton.me",
}

SKIP_DOMAINS = {
    "google.com", "google.co.kr", "youtube.com",
    "saramin.co.kr", "jobkorea.co.kr", "wanted.co.kr",
    "incruit.com", "alba.co.kr", "catch.co.kr",
    "naver.com", "naver.me", "navercorp.com",
    "daum.net", "kakao.com",
    "facebook.com", "instagram.com", "twitter.com", "x.com",
    "linkedin.com", "blog.naver.com", "tistory.com",
    "wikipedia.org", "namu.wiki", "namuwiki.kr",
    "jobplanet.co.kr", "glassdoor.com",
    "thevc.kr", "rocketpunch.com",
    "albamon.com", "nicebizinfo.com", "moneypin.biz", "bizno.net",
    "career.rememberapp.co.kr", "blog.kakaocdn.net",
    "allthatcompany.com", "hiseoul.sba.kr", "teamblind.com",
    "demoday.co.kr", "comp.wisereport.co.kr",
    "greetinghr.com", "ninehire.site",
    "tiktok.com", "threads.net",
}

AD_PLATFORM_DOMAINS = {
    "cafe24.com", "modoo.at", "wixsite.com", "wix.com",
    "wordpress.com", "tistory.com", "blog.me",
    "shopby.co.kr", "sixshop.com", "imweb.me",
    "creatorlink.net", "dothome.co.kr",
}


# ═══════════════════════════════════════
# 회사명 정규화
# ═══════════════════════════════════════

_COMPANY_SUFFIXES = re.compile(
    r"\s*\(?\s*(?:주\)|주식회사|㈜|\(주\)|\bInc\.?\b|\bCo\.,?\s*Ltd\.?\b|\bCorp\.?\b)\s*",
    re.IGNORECASE,
)
_WHITESPACE = re.compile(r"\s+")


def normalize_company_name(name: str) -> str:
    n = name.strip()
    n = _COMPANY_SUFFIXES.sub("", n)
    n = n.replace("(", "").replace(")", "")
    n = _WHITESPACE.sub("", n)
    n = n.lower()
    return n


# ═══════════════════════════════════════
# Rate-limited HTTP (스레드 안전)
# ═══════════════════════════════════════

_last_request_time = {}
_rate_limit_lock = threading.Lock()


def _rate_limit(url, min_interval=1.0):
    parsed = urlparse(url)
    domain = parsed.netloc
    with _rate_limit_lock:
        now = time.time()
        last = _last_request_time.get(domain, 0)
        wait = min_interval - (now - last)
        if wait > 0:
            _last_request_time[domain] = now + wait
        else:
            _last_request_time[domain] = now
    if wait > 0:
        time.sleep(wait)


def _fetch_page(url, timeout=8, max_retries=2, min_interval=1.0, return_final_url=False):
    _rate_limit(url, min_interval)
    for attempt in range(max_retries + 1):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=timeout, allow_redirects=True)
            if resp.status_code != 200:
                logger.debug(f"HTTP {resp.status_code}: {url}")
                return (None, url) if return_final_url else None
            if return_final_url:
                return resp.text, resp.url
            return resp.text
        except (requests.RequestException, UnicodeError) as e:
            if attempt < max_retries:
                delay = 3 * (attempt + 1)
                logger.debug(f"재시도 {attempt+1}/{max_retries} ({delay}s 대기): {url} — {e}")
                time.sleep(delay)
            else:
                logger.debug(f"요청 실패: {url} — {e}")
                return (None, url) if return_final_url else None


def _fetch_with_params(url, params, timeout=15, max_retries=2, min_interval=1.0):
    _rate_limit(url, min_interval)
    for attempt in range(max_retries + 1):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=timeout, allow_redirects=True)
            resp.raise_for_status()
            return resp
        except requests.RequestException as e:
            if attempt < max_retries:
                delay = 3 * (attempt + 1)
                logger.debug(f"재시도 {attempt+1}/{max_retries} ({delay}s 대기): {url} — {e}")
                time.sleep(delay)
            else:
                logger.warning(f"요청 실패: {url} — {e}")
                return None


# ═══════════════════════════════════════
# 유틸리티
# ═══════════════════════════════════════

def is_valid_email(email):
    email = email.lower().strip()
    if not EMAIL_PATTERN.match(email):
        return False
    domain = email.split("@")[1]
    if domain in IGNORE_EMAIL_DOMAINS:
        return False
    if email in IGNORE_EMAILS_EXACT:
        return False
    for prefix in IGNORE_EMAIL_PREFIXES:
        if email.startswith(prefix):
            return False
    for ext in IGNORE_EXTENSIONS:
        if email.endswith(ext):
            return False
    local = email.split("@")[0]
    if len(local) > 30 and re.match(r"^[a-f0-9]+$", local):
        return False
    return True


def _extract_emails_from_html(html):
    emails = set()
    for email in EMAIL_PATTERN.findall(html):
        if is_valid_email(email):
            emails.add(email.lower())
    soup = BeautifulSoup(html, "lxml")
    for a in soup.select("a[href^='mailto:']"):
        mailto = a["href"].replace("mailto:", "").split("?")[0].strip()
        if EMAIL_PATTERN.match(mailto) and is_valid_email(mailto):
            emails.add(mailto.lower())
    return emails


def _find_contact_links(html, base_url):
    soup = BeautifulSoup(html, "lxml")
    contact_keywords = [
        "contact", "문의", "연락", "오시는", "회사소개", "about",
        "support", "고객센터", "고객지원", "채용", "recruit", "career",
        "인재채용", "footer", "sitemap",
    ]
    found_urls = set()
    for a in soup.select("a[href]"):
        href = a.get("href", "").strip()
        text = a.get_text(strip=True).lower()
        href_lower = href.lower()
        if href.startswith("mailto:") or href.startswith("tel:"):
            continue
        is_contact = any(kw in text or kw in href_lower for kw in contact_keywords)
        if not is_contact:
            continue
        if href.startswith("http"):
            parsed = urlparse(href)
            base_parsed = urlparse(base_url)
            if parsed.netloc != base_parsed.netloc:
                continue
            full_url = href
        elif href.startswith("/"):
            full_url = base_url.rstrip("/") + href
        elif href.startswith("#"):
            continue
        else:
            full_url = base_url.rstrip("/") + "/" + href
        found_urls.add(full_url)
    return found_urls


def _pick_best_email(emails):
    if not emails:
        return ""
    priority = [
        ["recruit", "hr", "career", "채용", "인사", "hiring"],
        ["info", "contact", "support", "admin", "inquiry", "문의"],
        ["biz", "business", "sales", "office"],
    ]
    for tier in priority:
        for prefix in tier:
            for e in emails:
                if e.startswith(prefix):
                    return e
    return sorted(emails)[0]


# ═══════════════════════════════════════
# CSV 기반 중복 체크 (Git 공유용)
# ═══════════════════════════════════════

def load_history_from_csvs():
    seen_companies = {}   # normalized_name -> date_str
    seen_posting_ids = set()

    if not os.path.exists(OUTPUT_DIR):
        return seen_companies, seen_posting_ids

    for fname in sorted(os.listdir(OUTPUT_DIR)):
        if not fname.endswith(".csv"):
            continue

        date_str = ""
        match = re.search(r"(\d{8})_\d{4}", fname)
        if match:
            d = match.group(1)
            date_str = f"{d[:4]}-{d[4:6]}-{d[6:8]}"

        filepath = os.path.join(OUTPUT_DIR, fname)
        try:
            with open(filepath, "r", encoding="utf-8-sig") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    name = row.get("기업명", "").strip()
                    if name:
                        normalized = normalize_company_name(name)
                        seen_companies[normalized] = date_str
        except (csv.Error, KeyError, UnicodeDecodeError):
            continue

    return seen_companies, seen_posting_ids


def load_emails_from_csvs():
    email_map = {}    # email -> company_name
    domain_map = {}   # email_domain -> company_name

    if not os.path.exists(OUTPUT_DIR):
        return email_map, domain_map

    for fname in sorted(os.listdir(OUTPUT_DIR)):
        if not fname.endswith(".csv"):
            continue
        filepath = os.path.join(OUTPUT_DIR, fname)
        try:
            with open(filepath, "r", encoding="utf-8-sig") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    email = row.get("이메일", "").strip().lower()
                    name = row.get("기업명", "").strip()
                    if email and name:
                        email_map[email] = name
                        domain = email.split("@")[1]
                        domain_map[domain] = name
        except (csv.Error, KeyError, UnicodeDecodeError):
            continue

    return email_map, domain_map


def is_company_in_cooldown_csv(seen_companies, company_name):
    normalized = normalize_company_name(company_name)
    date_str = seen_companies.get(normalized)
    if not date_str:
        return False
    try:
        last_at = datetime.strptime(date_str, "%Y-%m-%d")
        return (datetime.now() - last_at).days < COMPANY_COOLDOWN_DAYS
    except (ValueError, TypeError):
        return False


# ═══════════════════════════════════════
# DB (로컬 캐시 — 없어도 CSV로 동작)
# ═══════════════════════════════════════

def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    c.execute("""
        CREATE TABLE IF NOT EXISTS postings (
            posting_id TEXT PRIMARY KEY,
            source TEXT,
            company_name TEXT,
            keyword TEXT,
            collected_at TEXT
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS companies (
            company_name TEXT PRIMARY KEY,
            normalized_name TEXT,
            ceo_name TEXT,
            keywords TEXT,
            email TEXT,
            website TEXT,
            last_csv_at TEXT
        )
    """)

    # 기존 DB에 normalized_name 컬럼 없으면 추가
    try:
        c.execute("SELECT normalized_name FROM companies LIMIT 1")
    except sqlite3.OperationalError:
        c.execute("ALTER TABLE companies ADD COLUMN normalized_name TEXT")

    c.execute("""
        CREATE INDEX IF NOT EXISTS idx_normalized_name
        ON companies(normalized_name)
    """)

    conn.commit()
    return conn


def is_posting_seen(conn, posting_id):
    c = conn.cursor()
    c.execute("SELECT 1 FROM postings WHERE posting_id = ?", (posting_id,))
    return c.fetchone() is not None


def save_posting(conn, posting_id, source, company_name, keyword):
    c = conn.cursor()
    c.execute("""
        INSERT OR IGNORE INTO postings (posting_id, source, company_name, keyword, collected_at)
        VALUES (?, ?, ?, ?, ?)
    """, (posting_id, source, company_name, keyword, datetime.now().isoformat()))
    conn.commit()


def is_company_in_cooldown(conn, company_name):
    normalized = normalize_company_name(company_name)
    c = conn.cursor()
    c.execute("SELECT last_csv_at FROM companies WHERE normalized_name = ?", (normalized,))
    row = c.fetchone()
    if not row or not row[0]:
        c.execute("SELECT last_csv_at FROM companies WHERE company_name = ?", (company_name,))
        row = c.fetchone()
        if not row or not row[0]:
            return False
    try:
        last_at = datetime.fromisoformat(row[0])
        return (datetime.now() - last_at).days < COMPANY_COOLDOWN_DAYS
    except (ValueError, TypeError):
        return False


def save_company(conn, company, included_in_csv=False):
    c = conn.cursor()
    last_csv_at = datetime.now().isoformat() if included_in_csv else None
    normalized = normalize_company_name(company["company_name"])

    c.execute("SELECT last_csv_at FROM companies WHERE normalized_name = ?", (normalized,))
    existing = c.fetchone()

    if existing and not included_in_csv:
        c.execute("""
            INSERT OR REPLACE INTO companies
            (company_name, normalized_name, ceo_name, keywords, email, website, last_csv_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            company["company_name"], normalized,
            company.get("ceo_name", ""),
            company.get("keywords", ""),
            company.get("email", ""),
            company.get("website", ""),
            existing[0],
        ))
    else:
        c.execute("""
            INSERT OR REPLACE INTO companies
            (company_name, normalized_name, ceo_name, keywords, email, website, last_csv_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            company["company_name"], normalized,
            company.get("ceo_name", ""),
            company.get("keywords", ""),
            company.get("email", ""),
            company.get("website", ""),
            last_csv_at,
        ))
    conn.commit()


# ═══════════════════════════════════════
# 사람인 검색
# ═══════════════════════════════════════

def search_saramin(keyword, page=1):
    url = "https://www.saramin.co.kr/zf_user/search/recruit"
    params = {
        "searchType": "search",
        "searchword": keyword,
        "recruitPage": page,
        "recruitSort": "relation",
        "recruitPageCount": "40",
        "inner_com_type": "",
        "company_cd": "0,1,2,3,4,5,6,7,8,9",
        "show_applied": "n",
        "quick_apply": "",
        "except_read": "",
        "ai_head_498": "",
        "searchPeriod": "7",
    }

    resp = _fetch_with_params(url, params, timeout=15, min_interval=2.0)
    if not resp:
        logger.warning(f"사람인 '{keyword}' 검색 실패")
        return []

    soup = BeautifulSoup(resp.text, "lxml")
    results = []

    job_items = soup.select(".item_recruit")
    if not job_items:
        job_items = soup.select("[class*='recruit']")

    for item in job_items:
        corp_tag = item.select_one(".corp_name a, .company_nm a, .corp_name, .company_nm")
        if not corp_tag:
            continue
        company_name = corp_tag.get_text(strip=True)
        if not company_name:
            continue

        title_tag = item.select_one(".job_tit a, .recruit_title a, .notification_info a")
        job_title = title_tag.get_text(strip=True) if title_tag else ""

        posting_id = ""
        if title_tag and title_tag.get("href"):
            match = re.search(r"rec_idx=(\d+)", title_tag["href"])
            if match:
                posting_id = f"saramin_{match.group(1)}"

        corp_link = ""
        link_tag = corp_tag if corp_tag.name == "a" else corp_tag.find("a")
        if link_tag and link_tag.get("href"):
            corp_link = link_tag["href"]
            if not corp_link.startswith("http"):
                corp_link = "https://www.saramin.co.kr" + corp_link

        results.append({
            "posting_id": posting_id,
            "source": "saramin",
            "company_name": company_name,
            "job_title": job_title,
            "keyword": keyword,
            "corp_link": corp_link,
        })

    return results


def get_company_info_from_saramin(corp_link):
    info = {"ceo_name": "", "website": ""}
    if not corp_link:
        return info

    html = _fetch_page(corp_link, timeout=10)
    if not html:
        return info

    soup = BeautifulSoup(html, "lxml")

    for dt in soup.select("dt"):
        text = dt.get_text(strip=True)
        if "대표자" in text or "대표이사" in text:
            dd = dt.find_next_sibling("dd")
            if dd:
                info["ceo_name"] = dd.get_text(strip=True)
            break

    if not info["ceo_name"]:
        for th in soup.select("th"):
            text = th.get_text(strip=True)
            if "대표" in text:
                td = th.find_next_sibling("td")
                if td:
                    info["ceo_name"] = td.get_text(strip=True)
                break

    for a in soup.select("a[href]"):
        href = a.get("href", "")
        text = a.get_text(strip=True)
        if ("홈페이지" in text or "homepage" in text.lower()) and href.startswith("http"):
            info["website"] = href
            break

    if not info["website"]:
        for tag in soup.select("[class*='homepage'], [class*='url'], [class*='site']"):
            link = tag.get("href") or tag.get("data-href", "")
            if link.startswith("http"):
                info["website"] = link
                break

    if not info["website"]:
        for dt in soup.select("dt"):
            text = dt.get_text(strip=True)
            if "홈페이지" in text or "URL" in text:
                dd = dt.find_next_sibling("dd")
                if dd:
                    link_tag = dd.find("a")
                    if link_tag and link_tag.get("href", "").startswith("http"):
                        info["website"] = link_tag["href"]
                break

    return info


# ═══════════════════════════════════════
# 잡코리아 검색
# ═══════════════════════════════════════

def search_jobkorea(keyword, page=1):
    url = "https://www.jobkorea.co.kr/Search/"
    params = {
        "stext": keyword,
        "tabType": "recruit",
        "Page_No": page,
    }

    resp = _fetch_with_params(url, params, timeout=15, min_interval=2.0)
    if not resp:
        logger.warning(f"잡코리아 '{keyword}' 검색 실패")
        return []

    soup = BeautifulSoup(resp.text, "lxml")
    results = []

    links = soup.select("a[href*='/Recruit/GI_Read/']")
    seen_ids = set()

    for a in links:
        href = a.get("href", "")
        match = re.search(r"/GI_Read/(\d+)", href)
        if not match:
            continue
        gid = match.group(1)
        if gid in seen_ids:
            continue

        text = a.get_text(strip=True)
        if not text:
            continue

        parent = a.parent
        while parent and parent.name != "body":
            sibling_links = parent.select(f"a[href*='/GI_Read/{gid}']")
            if len(sibling_links) >= 2:
                texts = [l.get_text(strip=True) for l in sibling_links if l.get_text(strip=True)]
                if len(texts) >= 2:
                    job_title = texts[0]
                    company_name = texts[1]
                    seen_ids.add(gid)
                    results.append({
                        "posting_id": f"jobkorea_{gid}",
                        "source": "jobkorea",
                        "company_name": company_name,
                        "job_title": job_title,
                        "keyword": keyword,
                        "corp_link": "",
                    })
                break
            parent = parent.parent

    return results


# ═══════════════════════════════════════
# 원티드 검색
# ═══════════════════════════════════════

def search_wanted(keyword, page=1):
    url = "https://www.wanted.co.kr/api/v4/jobs"
    limit = 20
    offset = (page - 1) * limit
    params = {
        "query": keyword,
        "country": "kr",
        "job_sort": "job.latest_order",
        "limit": limit,
        "offset": offset,
        "locations": "all",
        "years": -1,
    }

    resp = _fetch_with_params(url, params, timeout=15, min_interval=2.0)
    if not resp:
        logger.warning(f"원티드 '{keyword}' 검색 실패")
        return []

    try:
        data = resp.json()
    except ValueError:
        logger.warning(f"원티드 '{keyword}' JSON 파싱 실패")
        return []

    results = []
    for job in data.get("data", []):
        company = job.get("company", {})
        company_name = company.get("name", "").strip()
        if not company_name:
            continue

        job_id = job.get("id", "")
        position = job.get("position", "")

        results.append({
            "posting_id": f"wanted_{job_id}" if job_id else "",
            "source": "wanted",
            "company_name": company_name,
            "job_title": position,
            "keyword": keyword,
            "corp_link": "",
        })

    return results


# ═══════════════════════════════════════
# 구글/네이버 검색으로 홈페이지 찾기
# ═══════════════════════════════════════

def _is_plausible_website(company_name, domain):
    name_lower = company_name.lower()
    domain_lower = domain.lower().replace("www.", "")
    domain_base = domain_lower.split(".")[0]

    eng_parts = re.findall(r"[a-z]+", name_lower)
    for part in eng_parts:
        if len(part) >= 3 and part in domain_base:
            return True

    if len(domain_base) <= 2:
        return True

    if domain_lower in AD_PLATFORM_DOMAINS:
        return False

    return True


def _extract_website_from_search_results(soup, company_name):
    candidates = []

    for a in soup.select("a[href]"):
        href = a.get("href", "")
        if href.startswith("/url?"):
            match = re.search(r"q=(https?://[^&]+)", href)
            if match:
                href = match.group(1)
        if not href.startswith("http"):
            continue

        parsed = urlparse(href)
        domain = parsed.netloc.lower().replace("www.", "")

        if any(skip in domain for skip in SKIP_DOMAINS):
            continue

        candidates.append((f"{parsed.scheme}://{parsed.netloc}", domain))

    for url, domain in candidates:
        if _is_plausible_website(company_name, domain):
            return url

    if candidates:
        url, domain = candidates[0]
        logger.info(f"  회사명-도메인 유사도 미확인: '{company_name}' -> {domain}")
        return url

    return ""


def search_google_for_website(company_name):
    query = f"{company_name} 공식 홈페이지"
    url = "https://www.google.com/search"
    params = {"q": query, "hl": "ko", "num": 5}

    resp = _fetch_with_params(url, params, timeout=10, min_interval=3.0)
    if not resp:
        return ""

    soup = BeautifulSoup(resp.text, "lxml")
    return _extract_website_from_search_results(soup, company_name)


def search_naver_for_website(company_name):
    query = f"{company_name} 공식 홈페이지"
    url = "https://search.naver.com/search.naver"
    params = {"query": query}

    resp = _fetch_with_params(url, params, timeout=10, min_interval=2.0)
    if not resp:
        return ""

    soup = BeautifulSoup(resp.text, "lxml")
    return _extract_website_from_search_results(soup, company_name)


def find_company_website(company_name):
    website = search_google_for_website(company_name)
    if website:
        return website
    time.sleep(1)
    return search_naver_for_website(company_name)


def get_ceo_from_website(html):
    if not html:
        return ""

    garbage_words = {
        "이사", "전화", "번호", "인사", "인사말", "브랜드", "서비스",
        "기업", "회사", "사이트", "홈페이지", "이미지", "카테고리",
        "아르바이", "스타트업", "솔루션", "미디어", "인터뷰",
        "제품", "상품", "매장", "지점", "사업", "프로젝트",
        "선임", "주관", "계약", "화면", "원장", "커피",
        "차량", "후보", "연구", "제약", "강소", "자명",
        "전화번호", "아르바이트", "봉새롬",
    }

    patterns = [
        r"대표(?:이사|자)\s*[:：]\s*([가-힣]{2,4})",
        r"CEO\s*[:：]\s*([가-힣]{2,4})",
        r"대표(?:이사|자)\s*</(?:dt|th|td|span|div|strong)>\s*<(?:dd|td|span|div)[^>]*>\s*([가-힣]{2,4})",
    ]
    for pat in patterns:
        match = re.search(pat, html)
        if match:
            name = match.group(1).strip()
            if name not in garbage_words and len(name) >= 2:
                return name
    return ""


def get_company_info_by_search(company_name):
    info = {"ceo_name": "", "website": ""}

    website = find_company_website(company_name)
    if not website:
        return info

    info["website"] = website

    html = _fetch_page(website)
    if html:
        info["ceo_name"] = get_ceo_from_website(html)

        if not info["ceo_name"]:
            for path in ["/about", "/about-us", "/company", "/회사소개", "/company/about"]:
                about_html = _fetch_page(website.rstrip("/") + path)
                if about_html:
                    ceo = get_ceo_from_website(about_html)
                    if ceo:
                        info["ceo_name"] = ceo
                        break

    return info


# ═══════════════════════════════════════
# 이메일 수집 (리다이렉트 추적)
# ═══════════════════════════════════════

def scrape_email_from_website(url):
    if not url:
        return ""

    parsed = urlparse(url)
    base_url = f"{parsed.scheme}://{parsed.netloc}"

    # 리다이렉트 감지
    result = _fetch_page(base_url, return_final_url=True)
    if result[0] is None:
        main_html = None
        actual_base = base_url
    else:
        main_html = result[0]
        final_url = result[1]
        actual_parsed = urlparse(final_url)
        actual_base = f"{actual_parsed.scheme}://{actual_parsed.netloc}"
        if actual_base != base_url:
            logger.info(f"  리다이렉트 감지: {base_url} -> {actual_base}")

    all_emails = set()
    visited = set()

    paths_to_check = [
        "",
        "/contact", "/contact-us", "/contact_us",
        "/about", "/about-us", "/about_us",
        "/company", "/company/about",
        "/support", "/help",
        "/recruit", "/careers", "/career", "/jobs",
        "/inquiry", "/qna",
        "/문의", "/회사소개", "/채용", "/오시는길",
        "/customer", "/customer/inquiry",
        "/cs", "/cs/contact",
        "/footer",
    ]

    # 1차: 고정 경로 탐색
    for path in paths_to_check:
        check_url = actual_base + path
        if check_url in visited:
            continue
        visited.add(check_url)

        if path == "" and main_html:
            html = main_html
        else:
            html = _fetch_page(check_url)

        if not html:
            continue

        emails = _extract_emails_from_html(html)
        all_emails.update(emails)

        if all_emails:
            break

    # 2차: 메인 페이지 내부 링크 탐색
    if not all_emails:
        if not main_html:
            main_html = _fetch_page(actual_base)
        if main_html:
            all_emails.update(_extract_emails_from_html(main_html))

            if not all_emails:
                contact_links = _find_contact_links(main_html, actual_base)
                for link in list(contact_links)[:5]:
                    if link in visited:
                        continue
                    visited.add(link)
                    html = _fetch_page(link)
                    if html:
                        emails = _extract_emails_from_html(html)
                        all_emails.update(emails)
                        if all_emails:
                            break

    # 3차: footer 영역
    if not all_emails:
        if not main_html:
            main_html = _fetch_page(actual_base)
        if main_html:
            soup = BeautifulSoup(main_html, "lxml")
            footer = soup.find("footer") or soup.select_one("[class*='footer']")
            if footer:
                for email in EMAIL_PATTERN.findall(str(footer)):
                    if is_valid_email(email):
                        all_emails.add(email.lower())

    return _pick_best_email(all_emails)


# ═══════════════════════════════════════
# 메인
# ═══════════════════════════════════════

TARGET_EMAILS = 50
MAX_PAGES = 10
MAX_WORKERS = 4


def collect_candidates(conn, seen_companies):
    seen_names = set()  # 정규화된 이름 기준

    for page in range(1, MAX_PAGES + 1):
        has_results = False

        for site_name, search_fn in [("사람인", search_saramin), ("잡코리아", search_jobkorea), ("원티드", search_wanted)]:
            for kw in KEYWORDS:
                print(f"    [{site_name}] '{kw}' p{page}...", end=" ", flush=True)

                results = search_fn(kw, page=page)
                new_count = 0

                for r in results:
                    pid = r["posting_id"]

                    if pid and is_posting_seen(conn, pid):
                        continue

                    if pid:
                        save_posting(conn, pid, r["source"], r["company_name"], kw)

                    name = r["company_name"]
                    normalized = normalize_company_name(name)

                    if normalized in seen_names:
                        continue

                    if is_company_in_cooldown_csv(seen_companies, name):
                        continue
                    if is_company_in_cooldown(conn, name):
                        continue

                    seen_names.add(normalized)
                    new_count += 1
                    has_results = True

                    yield {
                        "company_name": name,
                        "keywords": kw,
                        "corp_link": r.get("corp_link", ""),
                        "job_title": r["job_title"],
                        "source": r["source"],
                        "ceo_name": "",
                        "email": "",
                        "website": "",
                    }

                print(f"{len(results)}건, 신규 {new_count}건")
                time.sleep(2)

        if not has_results:
            print(f"\n  페이지 {page}에서 더 이상 신규 공고 없음. 검색 종료.")
            break


def process_company(data):
    name = data["company_name"]
    already_searched_google = False

    info = {"ceo_name": "", "website": ""}
    if data["corp_link"]:
        info = get_company_info_from_saramin(data["corp_link"])
    else:
        info = get_company_info_by_search(name)
        already_searched_google = True

    if not info["website"] and not already_searched_google:
        search_info = get_company_info_by_search(name)
        if search_info["website"]:
            info["website"] = search_info["website"]
        if not info["ceo_name"] and search_info["ceo_name"]:
            info["ceo_name"] = search_info["ceo_name"]

    data["ceo_name"] = info["ceo_name"]
    data["website"] = info["website"]

    if data["website"]:
        data["email"] = scrape_email_from_website(data["website"])

    return data


def setup_logging(verbose=False):
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )


def main():
    parser = argparse.ArgumentParser(description="채용 공고 회사 이메일 수집기")
    parser.add_argument("-n", type=int, default=TARGET_EMAILS,
                        help=f"수집 목표 건수 (기본값: {TARGET_EMAILS})")
    parser.add_argument("--workers", type=int, default=MAX_WORKERS,
                        help=f"병렬 처리 워커 수 (기본값: {MAX_WORKERS})")
    parser.add_argument("--verbose", "-v", action="store_true",
                        help="디버그 로그 출력")
    args = parser.parse_args()

    setup_logging(verbose=args.verbose)
    target_emails = args.n

    print("=" * 60)
    print(" 채용 공고 회사 이메일 수집기 (사람인 + 잡코리아 + 원티드)")
    print(f" 실행 시각: {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    print(f" 목표: 이메일 {target_emails}건 수집")
    print(f" 회사 쿨다운: {COMPANY_COOLDOWN_DAYS}일")
    print(f" 병렬 워커: {args.workers}개")
    print("=" * 60)

    conn = init_db()
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print("\n기존 CSV 이력 로드 중...", end=" ", flush=True)
    seen_companies, _ = load_history_from_csvs()
    seen_emails, seen_domains = load_emails_from_csvs()
    print(f"{len(seen_companies)}개 회사, {len(seen_emails)}개 이메일 이력 발견")

    print(f"\n[수집 중] 이메일 {target_emails}건 목표로 진행합니다...")
    print("  공고 검색:")

    results_with_email = []
    results_no_email = []
    total_processed = 0
    email_usage = dict(seen_emails)
    domain_usage = dict(seen_domains)
    website_usage = {}  # website_domain -> count (오매칭 방지)

    def check_and_register_email(data):
        nonlocal total_processed
        total_processed += 1
        name = data["company_name"]
        ceo_status = data["ceo_name"] or "-"
        site_status = "O" if data["website"] else "X"

        if not data["email"]:
            results_no_email.append(data)
            print(f"  [{total_processed}] {name} — 대표: {ceo_status}, 사이트: {site_status}, 이메일: -")
            return False

        email = data["email"].lower()
        email_domain = email.split("@")[1]

        if email in email_usage:
            prev = email_usage[email]
            print(f"  [{total_processed}] {name} — 이메일: {email} X 중복 ('{prev}'과 동일)")
            results_no_email.append(data)
            return False

        if email_domain not in FREE_EMAIL_DOMAINS and email_domain in domain_usage:
            prev = domain_usage[email_domain]
            if normalize_company_name(prev) == normalize_company_name(name):
                print(f"  [{total_processed}] {name} — 이메일 도메인 중복 (@{email_domain}, '{prev}'), 스킵")
                results_no_email.append(data)
                return False

        if data["website"]:
            ws_domain = urlparse(data["website"]).netloc.lower().replace("www.", "")
            ws_count = website_usage.get(ws_domain, 0)
            if ws_count >= 3:
                print(f"  [{total_processed}] {name} — 이메일: {email} X 같은 사이트({ws_domain})에서 {ws_count}건, 오매칭 의심")
                results_no_email.append(data)
                return False
            website_usage[ws_domain] = ws_count + 1

        email_usage[email] = name
        if email_domain not in FREE_EMAIL_DOMAINS:
            domain_usage[email_domain] = name
        results_with_email.append(data)
        print(f"  [{total_processed}] {name} — 대표: {ceo_status}, 이메일: {email} O ({len(results_with_email)}/{target_emails})")
        return True

    def process_batch(batch_items):
        processed = []
        with ThreadPoolExecutor(max_workers=args.workers) as executor:
            future_to_candidate = {
                executor.submit(process_company, c): c for c in batch_items
            }
            for future in as_completed(future_to_candidate):
                candidate = future_to_candidate[future]
                try:
                    data = future.result()
                except Exception as e:
                    logger.warning(f"'{candidate['company_name']}' 처리 오류: {e}")
                    data = candidate
                processed.append(data)
        return processed

    BATCH_SIZE = args.workers
    batch = []

    for candidate in collect_candidates(conn, seen_companies):
        batch.append(candidate)

        if len(batch) < BATCH_SIZE:
            if len(results_with_email) >= target_emails:
                break
            continue

        processed = process_batch(batch)
        batch = []

        for data in processed:
            check_and_register_email(data)
            if len(results_with_email) >= target_emails:
                break

        if len(results_with_email) >= target_emails:
            print(f"\n  목표 {target_emails}건 달성!")
            break

    # 남은 배치 처리
    if batch and len(results_with_email) < target_emails:
        processed = process_batch(batch)
        for data in processed:
            check_and_register_email(data)

    # ── 배치 내 이메일 중복 제거 ──
    seen_in_batch = {}
    deduped_results = []
    for data in results_with_email:
        email = data["email"].lower()
        if email in seen_in_batch:
            print(f"  [중복 제거] '{data['company_name']}' 이메일 {email} -> '{seen_in_batch[email]}'과 중복")
            results_no_email.append(data)
        else:
            seen_in_batch[email] = data["company_name"]
            deduped_results.append(data)
    if len(results_with_email) != len(deduped_results):
        print(f"  -> 중복 제거: {len(results_with_email)}건 -> {len(deduped_results)}건")
    results_with_email = deduped_results

    # ── 결과 저장 ──
    timestamp = datetime.now().strftime("%Y%m%d_%H%M")
    csv_path = os.path.join(OUTPUT_DIR, f"recruit_{timestamp}.csv")

    email_count = len(results_with_email)

    with open(csv_path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(["기업명", "대표자명", "공고 키워드", "이메일", "홈페이지", "출처"])
        for data in results_with_email:
            save_company(conn, data, included_in_csv=True)
            writer.writerow([
                data["company_name"],
                data["ceo_name"],
                data["keywords"],
                data["email"],
                data["website"],
                data.get("source", ""),
            ])

    for data in results_no_email:
        save_company(conn, data, included_in_csv=False)

    conn.close()

    with_ceo = sum(1 for d in results_with_email if d["ceo_name"])

    print("\n" + "=" * 60)
    print(" 수집 완료!")
    print(f" 탐색한 회사: {total_processed}개")
    print(f" 이메일 수집: {email_count}건 (CSV에 저장됨)")
    if email_count < target_emails:
        print(f" 목표 {target_emails}건 미달 - 신규 공고가 부족합니다")
    print(f" 대표자명 수집: {with_ceo}건")
    print(f" 저장 위치: {csv_path}")
    print("=" * 60)


if __name__ == "__main__":
    main()
