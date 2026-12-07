import calendar, re, html, hashlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlencode,urlparse
from datetime import datetime,timezone
import requests,feedparser
from .settings import now
from .providers import stable
BLOCKED=('facebook.com','instagram.com','tiktok.com','reddit.com','quora.com','x.com','twitter.com','youtube.com','threads.net','telegram.me','t.me')
TRUSTED=('reuters.com','bloomberg.com','moneycontrol.com','economictimes.indiatimes.com','business-standard.com','cnbctv18.com','livemint.com','thehindubusinessline.com','nseindia.com','sebi.gov.in','financialexpress.com','ndtvprofit.com','newsable.asianetnews.com','indiashippingnews.com','psuwatch.com','lokmattimes.com','timesofindia.indiatimes.com','timesofindia.com','ndtv.com','thehindu.com','indianexpress.com','hindustantimes.com','businessinsider.in','businessupturn.com','bseindia.com','businessworld.in','theprint.in','fortuneindia.com','outlookbusiness.com')
def matches_domain(host,domains):
    return any(host==d or host.endswith('.'+d) for d in domains)
def host(url):
    return (urlparse(str(url)).hostname or '').lower().rstrip('.')
def source_policy(source_url,article_url,publisher):
    hosts=(host(source_url),host(article_url))
    if any(matches_domain(h,BLOCKED) for h in hosts): return 'blocked'
    if re.search(r'\b(facebook|instagram|reddit|quora|tiktok|twitter|youtube)\b',publisher,re.I): return 'blocked'
    if any(matches_domain(h,TRUSTED) for h in hosts): return 'trusted'
    return 'unverified'
# Shared by Silver discovery and the dashboard. Avoid generic instrument
# landing pages without excluding genuine results, deals or regulatory news.
NON_NEWS_PATTERN = r'(seasonal returns chart|stock price forecast|stock forecast|forecast & analyst predictions|stock price prediction|share price prediction|historical price data|historical prices|technical indicators chart|should you buy[^?]*[?]|share price today *[-–—]|stock price today *[-–—]|share price live *[-–—]|stock quote *[-–—])'

def newsworthy(headline):
    return bool(clean(headline)) and not re.search(NON_NEWS_PATTERN,clean(headline),re.I)

def clean(text):
    return ' '.join(html.unescape(re.sub(r'<[^>]*>',' ',str(text or ''))).split())
def short_name(name):
    return re.sub(r'\s+(?:limited|ltd\.?)\s*$', '', name, flags=re.I).strip()


def search_phrase(name, symbol):
    full = (name or symbol).replace('"', '').strip()
    short = short_name(full) or symbol
    # A one-word company name is often also a person's name.
    name = full if len(normalized(short).split()) == 1 else short
    return f'"{name}" when:3d'


def fetch_query(symbol, phrase):
    url='https://news.google.com/rss/search?'+urlencode({'q':phrase,'hl':'en-IN','gl':'IN','ceid':'IN:en'})
    r=requests.get(url,headers={'User-Agent':'Mozilla/5.0'},timeout=(2,5))
    r.raise_for_status()
    f=feedparser.parse(r.content)
    if f.bozo and not f.entries: raise ValueError('RSS parse failed')
    stamp=now(); out=[]
    for e in f.entries:
        src=e.get('source',{})
        pub=e.get('published_parsed')
        link=e.get('link','')
        published=datetime.fromtimestamp(calendar.timegm(pub),timezone.utc).isoformat() if pub else None
        original = next((entry.get('href') for entry in e.get('links', [])
                         if entry.get('rel') in ('alternate', 'canonical') and entry.get('href')
                         and host(entry['href']) != 'news.google.com'),None)
        out.append(dict(kind='news',article_id=stable(e.get('id') or link or e.get('title','')),
            symbol=symbol,headline=e.get('title',''),raw_text=e.get('summary',''),url=link,
            publisher=src.get('title',''),publisher_url=src.get('href',''),published_at=published,
            fetched_at=stamp.isoformat(),rss_query=phrase,raw_entry=dict(e),original_url=original,control=False))
    return out

def fetch(row, urgent=False, on_entries=None):
    symbol = row['symbol']
    company = search_phrase(row['name'], symbol)
    def with_fallback(entries):
        aliases=row.get('aliases') or [row['name'],symbol]
        if not urgent or any(e.get('published_at') and discovery_status(e,aliases) for e in entries):
            return entries
        # One bounded older-context query, only for an urgent search.
        # A fallback network failure must not discard the primary RSS results.
        try:
            fallback=fetch_query(symbol,company.replace('when:3d','when:7d'))
        except (requests.RequestException,ValueError,OSError):
            return entries
        if on_entries is not None:
            on_entries(fallback)
        return entries+fallback

    if not urgent or company == f'"{symbol}" when:3d':
        entries = fetch_query(symbol, company)
        if on_entries is not None:
            on_entries(entries)
        return with_fallback(entries)
    with ThreadPoolExecutor(max_workers=2) as pool:
        requests_by_query = [pool.submit(fetch_query, symbol, phrase)
                             for phrase in (company, f'"{symbol}" shares when:3d')]
        results = {}
        failures = []
        for request in as_completed(requests_by_query):
            try:
                entries = request.result()
            except (requests.RequestException, ValueError) as exc:
                failures.append(exc)
            else:
                results[request] = entries
                if on_entries is not None:
                    on_entries(entries)
        if len(failures) == len(requests_by_query):
            raise failures[0]
        entries = [entry for request in requests_by_query for entry in results.get(request, ())]
    return with_fallback(entries)

def normalized(text):
    return ' '.join(re.findall(r'[^\W_]+', text.casefold()))


def relevant(text, aliases):
    haystack = ' ' + normalized(text) + ' '
    for alias in aliases:
        full = normalized(alias)
        short = normalized(short_name(alias))
        # Preserve legal names and distinctive multiword aliases.
        for value in {full, short}:
            if len(value.split()) >= 2 and ' ' + value + ' ' in haystack:
                return True
        # A bare single-word name/ticker is not an entity match.
        if len(short) >= 3 and len(short.split()) == 1:
            ticker = re.escape(short)
            if re.search(r'\b(?:nse|bse) '+ticker+r'\b|\b'+ticker+
                         r' (?:share price|stock price|shares (?:rise|fall|gain|drop|jump|slip|rally|surge|tumble|in focus)|stock (?:rises|falls|gains|drops|jumps|rallies|surges)|quarterly results|q[1-4] (?:results|earnings|profit|revenue)|reports (?:profits?|loss(?:es)?|earnings|revenue|results))\b', haystack):
                return True
    return False


def discovery_status(event,aliases):
    if event.get('control'): return None
    try:
        from .settings import parse_time
        url=urlparse(str(event.get('url') or ''))
        if url.scheme not in ('https','http') or not url.hostname or not clean(event.get('headline')): return None
        parse_time(event['fetched_at'])
        policy=source_policy(event.get('publisher_url',''),event.get('url',''),event.get('publisher') or '')
        if policy=='blocked': return None
        if re.search(r'\bshare price\s*[-–—]\s*(?:upstox|groww|moneycontrol)\s*$',clean(event.get('headline')),re.I): return None
        if not newsworthy(event.get('headline')) or not relevant(clean(event.get('headline')),aliases): return None
        return 'TRUSTED_PENDING' if policy=='trusted' else 'UNVERIFIED_SOURCE'
    except (ValueError,TypeError,KeyError,AttributeError): return None
