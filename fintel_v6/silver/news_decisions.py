"""Share durable news decisions between search serving and the Bronze replay."""
import hashlib
import os
import re
import time
import unicodedata
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from datetime import timedelta

from psycopg.types.json import Jsonb

from ..common.db import connect
from ..common.news import clean, relevant, discovery_status, host, newsworthy
from ..common.publisher import approved, category
from ..common.settings import now, parse_time, flag
from .index import SemanticIndex
from .models import finbert

PREDICTION = ('sentiment', 'positive', 'negative', 'neutral', 'score')


def validate(event, aliases):
    row = {key: event.get(key) for key in ('article_id', 'symbol', 'publisher', 'url')}
    row['headline'] = clean(event.get('headline'))
    discovered = parse_time(event['fetched_at'])
    if event.get('control'):
        return dict(row, published_at=parse_time(event['published_at']), fetched_at=discovered,
                    control=True, outcome='CLOCK')
    if not all(row.get(key) for key in ('article_id', 'symbol', 'headline', 'url')):
        raise ValueError('missing article fields')
    if not newsworthy(row['headline']):
        raise ValueError('generic quote/forecast page')
    if event.get('delivery_variant') != 'publisher_verified':
        # Previously retained raw RSS deliveries may predate the direct mode.
        # Revalidate the original source, relevance and chronology; never promote
        # arbitrary pending publisher events or fabricate evidence.
        retained_rss=(flag('V6_RSS_REVALIDATE_RAW') and not event.get('delivery_variant')
                      and event.get('rss_query') and event.get('publisher_url')
                      and event.get('published_at'))
        if not flag('V6_RSS_DIRECT') or (event.get('delivery_variant') != 'rss_reported' and not retained_rss):
            return dict(row, fetched_at=discovered, outcome='PENDING_VERIFICATION')
        if not discovery_status(event, aliases) or not host(event.get('publisher_url','')):
            raise ValueError('RSS company/source evidence required')
        published = parse_time(event['published_at'])
        if not published <= discovered <= now():
            raise ValueError('invalid RSS publication chronology')
        row.update(published_at=published, fetched_at=discovered, reason='RSS_REPORTED',
                   historical=discovered-published > timedelta(minutes=10),
                   text=row['headline'], category=category(row['headline']),
                   discovered_at=discovered,rss_published_at=published,publisher_modified_at=None)
        row['content_hash']='verified:'+hashlib.sha256(row['text'].casefold().encode()).hexdigest()
        return row
    original = event['original_url']
    if not approved(original) or not relevant(row['headline'], aliases):
        raise ValueError('publisher approval required')
    published = parse_time(event['publisher_published_at'])
    verified = parse_time(event['verified_at'])
    if not (published <= verified and discovered <= verified <= now()):
        raise ValueError('invalid publication evidence chronology')
    row.update(url=original, published_at=published, fetched_at=verified, reason='PUBLISHER_VERIFIED',
               historical=verified-published > timedelta(minutes=10),
               text=row['headline'], category=event['news_category'], discovered_at=discovered,
               rss_published_at=parse_time(event['published_at']) if event.get('published_at') else None,
               publisher_modified_at=parse_time(event['publisher_modified_at']) if event.get('publisher_modified_at') else None)
    row['content_hash'] = 'verified:' + hashlib.sha256(row['text'].casefold().encode()).hexdigest()
    return row


def exact_keys(row):
    text=unicodedata.normalize('NFKC',row['text']).casefold()
    title=' '.join(re.findall(r"[+−-]?\d+(?:[.,]\d+)*%?|[^\W\d_]+",text))
    url=urlsplit(row['url'])
    args=sorted((key,value) for key,value in parse_qsl(url.query,keep_blank_values=True)
                if not key.lower().startswith('utm_') and key.lower() not in {'fbclid','gclid'})
    canonical=urlunsplit((url.scheme.lower(),url.netloc.lower(),url.path.rstrip('/') or '/',urlencode(args),''))
    values=(('title',title),('url',canonical),('id',row['article_id']))
    return tuple(kind+':'+hashlib.sha256(value.encode()).hexdigest() for kind,value in values if value)


def persist_publication(c, row):
    c.execute("""INSERT INTO news_publications
        (symbol,article_id,original_url,rss_published_at,publisher_published_at,publisher_modified_at,
         discovered_at,verified_at,processed_at,category,timestamp_source)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (symbol,article_id) DO UPDATE SET
        publisher_modified_at=greatest(news_publications.publisher_modified_at,excluded.publisher_modified_at)
        WHERE news_publications.publisher_published_at=excluded.publisher_published_at""",
        (row['symbol'],row['article_id'],row['url'],row['rss_published_at'],row['published_at'] if row['reason']=='PUBLISHER_VERIFIED' else None,
         row['publisher_modified_at'],row['discovered_at'],row['fetched_at'] if row['reason']=='PUBLISHER_VERIFIED' else None,now(),row['category'],row['reason']))



class Decisions:
    def __init__(self):
        self.index = SemanticIndex()
        if self.index.enabled:
            self.index.warm()
        finbert(['Financial market warmup'])
        if os.getenv('V6_FINBERT_BATCH_WARMUP','false').lower() == 'true':
            # Exercise real batch shapes before accepting Silver workload.
            # These synthetic inputs are never published or persisted.
            from .models import _infer, _FIN_LOCK
            with _FIN_LOCK:
                for size in (8, 4, 8):
                    _infer([('Financial markets report changes in earnings, revenue, '
                             'operating costs and investor expectations. ' * 4)
                            for _ in range(size)])

    def seed(self, rows):
        with connect() as c:
            for row in rows:
                canonical = row['outcome'] == 'CANONICAL'
                self.insert(c, row, row['canonical_id'] or row['article_id'], canonical)

    @staticmethod
    def insert(c, row, canonical_id, canonical):
        prediction = {key: row[key] for key in PREDICTION} if canonical else None
        c.execute("""INSERT INTO news_decisions
            (symbol,content_hash,article_id,canonical_id,published_at,fetched_at,text,embedding,prediction,model)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (row['symbol'], row['content_hash'], row['article_id'], canonical_id,
             row['published_at'], row['fetched_at'], row['text'], row.get('embedding'),
             Jsonb(prediction) if prediction else None, row.get('model')))

    def resolve(self, c, symbol, rows, timings=None):
        if not rows:
            return []
        c.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', ('fintel-news:' + symbol,))
        keyed = [(row, exact_keys(row)) for row in rows]
        keys = list({key for _, aliases in keyed for key in aliases})
        fingerprints = list({row['content_hash'] for row in rows})
        known = {r['key']: r['content_hash'] for r in c.execute("""
            SELECT key,content_hash FROM news_exact_keys WHERE symbol=%s AND key=ANY(%s)
            UNION ALL
            SELECT 'content:' || content_hash,content_hash FROM news_decisions
            WHERE symbol=%s AND content_hash=ANY(%s)""", (symbol,keys,symbol,fingerprints))}
        new_keys = {}
        for row, aliases in keyed:
            digest = row['content_hash']
            # Reopening an existing decision preserves its Kafka replay ownership.
            # For new content prefer article identity, then URL, then headline.
            match = known.get('content:'+digest) or next(
                (known[alias] for alias in reversed(aliases) if alias in known), digest)
            row['content_hash'] = match
            for alias in aliases:
                if alias not in known:
                    known[alias] = match
                    new_keys[alias] = match
        decisions = {r['content_hash']: r for r in c.execute(
            'SELECT * FROM news_decisions WHERE symbol=%s AND content_hash=ANY(%s)',
            (symbol, list({r['content_hash'] for r in rows})))}
        fresh = {}
        for row in rows:
            if row['content_hash'] not in decisions:
                fresh.setdefault(row['content_hash'], row)

        if fresh:
            self.classify_new(c, symbol, list(fresh.values()), timings)
            decisions.update({r['content_hash']: r for r in c.execute(
                'SELECT * FROM news_decisions WHERE symbol=%s AND content_hash=ANY(%s)', (symbol, list(fresh)))})

        if new_keys:
            with c.cursor() as cursor:
                cursor.executemany('INSERT INTO news_exact_keys VALUES (%s,%s,%s) ON CONFLICT DO NOTHING',
                                   [(symbol,key,digest) for key,digest in new_keys.items()])
        result = []
        for row in rows:
            decision = decisions[row['content_hash']]
            same_delivery = (row['article_id'], row['fetched_at']) == (decision['article_id'], decision['fetched_at'])
            source = [str(row[k]) for k in ('topic', 'partition', 'offset')] if 'topic' in row else None
            if same_delivery and source and decision['source'] is None:
                c.execute('UPDATE news_decisions SET source=%s WHERE symbol=%s AND content_hash=%s',
                          (source, symbol, row['content_hash']))
                decision['source'] = source
            owns = same_delivery and (source is None or source == decision['source'])
            row['canonical_id'] = decision['canonical_id']
            if owns and decision['prediction'] is not None:
                row.update(decision['prediction'], outcome='CANONICAL',
                           embedding=decision['embedding'], model=decision['model'])
            elif owns:
                row.update(outcome='SEMANTIC_DUPLICATE')
            else:
                row.update(outcome='EXACT_DUPLICATE', similarity=1.)
            if row["outcome"] == "CANONICAL":
                persist_publication(c, row)
            else:
                c.execute("""UPDATE news_publications SET publisher_modified_at=greatest(publisher_modified_at,%s)
                    WHERE symbol=%s AND article_id=%s AND publisher_published_at=%s""",
                    (row["publisher_modified_at"],symbol,row["article_id"],row["published_at"]))
            result.append(row)
        return result

    def classify_new(self, c, symbol, rows, timings=None):
        canonical = []
        duplicates = []
        vectors = None
        if self.index.enabled:
            started = time.perf_counter()
            vectors = self.index.embed([r['text'] for r in rows])
            if timings is not None:
                timings['embedding_ms'] += (time.perf_counter()-started)*1000
        if vectors is not None:
            start = min(r['published_at'] for r in rows)
            end = max(r['published_at'] for r in rows)
            history = c.execute("""SELECT d.article_id,d.symbol,d.published_at,d.text,d.embedding,p.category FROM news_decisions d
                JOIN news_publications p USING (symbol,article_id)
                WHERE d.symbol=%s AND prediction IS NOT NULL AND embedding IS NOT NULL
                AND content_hash LIKE 'verified:%%'
                AND published_at BETWEEN %s AND %s ORDER BY published_at DESC LIMIT %s""",
                (symbol, start - timedelta(hours=self.index.hours),
                 end + timedelta(hours=self.index.hours), self.index.limit))
            # Each transaction uses a private index snapshot, including earlier rows in this batch.
            index = SemanticIndex()
            index.enabled = True
            index.rows[symbol] = list(history)
            index.rebuild(symbol)
            for row, vector in zip(rows, vectors):
                match, _ = index.match(symbol, vector, row['text'], row['published_at'], category=row['category'])
                if match:
                    duplicates.append((row, match['article_id']))
                else:
                    row['embedding'] = vector.tolist()
                    index.add(row)
                    canonical.append(row)
        else:
            canonical = rows
        if canonical:
            started=time.perf_counter()
            predictions=finbert([r['text'] for r in canonical], metrics=timings)
            if timings is not None:
                timings['finbert_ms'] += (time.perf_counter()-started)*1000
            for row, prediction in zip(canonical, predictions):
                row.update(prediction, model=os.getenv('FINBERT_PATH', 'ProsusAI/finbert'))
                self.insert(c, row, row['article_id'], True)
        for row, canonical_id in duplicates:
            self.insert(c, row, canonical_id, False)
