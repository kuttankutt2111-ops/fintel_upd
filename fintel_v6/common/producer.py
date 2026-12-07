"""Independent stock/news processes. New subscriptions bypass the 600s timer."""
import requests
import argparse,concurrent.futures,logging,os,signal,threading,time,uuid
from datetime import timedelta
from .settings import TICK_INTERVAL,LIVE,MODE,STOCK_TOPIC,NEWS_TOPIC,NEWS_INTERVAL,now,session_open,log_setup,flag
from .nse import refresh,active
from .providers import Simulator,reference,live_quote,stable
from .news import fetch,discovery_status
from .publisher import approved, policy
from .publisher_feeds import configured_feeds, entries_for
from .verification import start as start_verification, jobs as verification_jobs
from .outbox import Outbox
from .preview import Preview
from .db import execute,query
from ..audit.log import record
LOG=logging.getLogger(__name__)
def status(symbol,kind,state,detail=''):
    try: execute("""INSERT INTO provider_status VALUES(%s,%s,%s,%s,now())
        ON CONFLICT(symbol,kind) DO UPDATE SET status=excluded.status,detail=excluded.detail,updated_at=now()""",(symbol,kind,state,detail))
    except Exception: LOG.warning('Provider status unavailable')
def fetch_stock(row):
    if LIVE:
        return live_quote(row)
    ref=dict(reference(row['symbol']))
    # Resume from the last persisted simulated observation, not a new open on every restart.
    saved=query("SELECT price FROM latest_market WHERE symbol=%s AND mode='sim'",(row['symbol'],))
    if saved: ref['resume_price']=saved[0]['price']
    return ref
def run(kind,stop):
    out=Outbox(kind); preview=Preview(kind,stop); sender=threading.Thread(target=out.send_loop,args=(stop,),daemon=True); sender.start()
    topic=STOCK_TOPIC if kind=='stock' else NEWS_TOPIC
    # Separate reserved priority workers keep new searches out of NIFTY prefetch backlog.
    normal=concurrent.futures.ThreadPoolExecutor(max_workers=4)
    priority=concurrent.futures.ThreadPoolExecutor(max_workers=2)
    jobs={}; last={}; seen_request={}; cache={}; seq={}; published_observations={}; rows=[]; last_sub=0; last_clock=0
    run_id=uuid.uuid4().hex; next_registry=0
    cache_lock=threading.Lock()
    wanted_preview=set()

    feeds = configured_feeds() if kind == 'news' else []
    feed_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1) if feeds else None
    verification = start_verification(out,topic,stop) if kind == 'news' and not flag('V6_RSS_DIRECT') else None
    if kind == 'news':
        policy(os.getenv('NEWS_PUBLISHER_POLICY', '{}'))
        # Resume the scheduled polling cadence after a process restart. The
        # successful fetch has already persisted its events in the outbox.
        # Explicit subscription requests still bypass this schedule.
        try:
            mono=time.monotonic()
            for item in query("SELECT symbol,updated_at FROM provider_status WHERE kind='news' AND status='FETCHED'"):
                age=max(0.,(now()-item['updated_at']).total_seconds())
                if age<NEWS_INTERVAL:
                    last[item['symbol']]=mono-age
        except Exception:
            LOG.exception('Could not restore news polling cadence; normal fetch will proceed')

    def publish_news(entries, aliases, urgent):
        if flag('V6_RSS_DIRECT'):
            # Preserve all raw observations. Only relevant, dated candidates are
            # classified; most recent first, with one reserved urgent article.
            eligible=[]; other=[]
            for e in entries:
                if e.get('published_at') and discovery_status(e,aliases):
                    eligible.append(dict(e,delivery_variant='rss_reported'))
                else:
                    other.append(e)
            eligible.sort(key=lambda e:e['published_at'],reverse=True)
            # The original RSS fields remain in each immutable raw event.
            # Do not send a second copy merely to attach a delivery marker.
            out.put(topic,eligible+other,urgent=eligible[:1] if urgent else ())
            preview.offer(entries)
            return
        candidates = [event for event in entries if discovery_status(event,aliases)
                      and approved(event.get('original_url') or event.get('publisher_url') or event['url'])]
        candidates.sort(key=lambda event:event.get('published_at') or '',reverse=True)
        out.put(topic,entries,verification=verification_jobs(candidates,aliases,urgent))
        preview.offer(entries)

    def fetch_news(row, urgent):
        def publish(entries):
            publish_news(entries,row['aliases'],urgent)

        def discover_direct():
            results=[]
            for url in feeds:
                try:
                    entries=entries_for(row,url)
                    publish(entries)
                    results.extend(entries)
                except (ValueError,OSError,requests.RequestException) as exc:
                    LOG.warning('Direct publisher feed unavailable: %s',type(exc).__name__)
            return results

        direct=feed_pool.submit(discover_direct) if feed_pool else None
        try:
            results=fetch(row,urgent=urgent,on_entries=publish)
        except (ValueError,OSError,requests.RequestException):
            if direct:
                entries=direct.result()
                if entries:
                    return entries
            raise
        return results+(direct.result() if direct else [])

    # Dedicated publication clock: provider HTTP/registry/DB waits cannot stop
    # generation for symbols that are already active.
    def ticker():
        anchor=time.monotonic()
        wall=now()
        slot=0
        last_report=anchor
        measured=[]
        ticks=0
        while not stop.is_set():
            try:
                current=time.monotonic()
                due=1 if LIVE else min(5, 1+int(max(0,current-(anchor+slot*TICK_INTERVAL))/TICK_INTERVAL))
                events=[]
                with cache_lock:
                    for _ in range(due):
                        scheduled=anchor+slot*TICK_INTERVAL
                        t=now() if LIVE else wall+timedelta(seconds=slot*TICK_INTERVAL)
                        measured.append(max(0,time.monotonic()-scheduled)*1000)
                        slot+=1
                        for sym,state in list(cache.items()):
                            seq[sym]=seq.get(sym,0)+1
                            if LIVE:
                                event=dict(state)
                                event['snapshot']=published_observations.get(sym)==event['event_id']
                                published_observations[sym]=event['event_id']
                            else:
                                event=state.next(sym,run_id,seq[sym],t)
                            event['publication_id']=stable(run_id,sym,seq[sym])
                            event['published_at']=t.isoformat()
                            events.append(event)
                if events:
                    out.put(topic,events)
                    ticks+=len(events)
                    preview.offer([e for e in events if e['symbol'] in wanted_preview])
                if current-last_report>=5:
                    ordered=sorted(measured)
                    record('tick_clock','stock',slot,now(),last_report,input_count=ticks,
                           slots=len(ordered),schedule_p95_ms=ordered[int((len(ordered)-1)*.95)],
                           schedule_max_ms=ordered[-1])
                    last_report=current
                    measured.clear()
                    ticks=0
            except Exception:
                LOG.exception('Ticker persistence failed')
                stop.set()
            deadline=anchor+slot*TICK_INTERVAL
            if LIVE and deadline<time.monotonic():
                anchor=time.monotonic()-slot*TICK_INTERVAL
                deadline=anchor+slot*TICK_INTERVAL
            stop.wait(max(0.,deadline-time.monotonic()))
    ticker_thread=None
    if kind=='stock':
        ticker_thread=threading.Thread(target=ticker,daemon=True,name='100ms-publisher')
        ticker_thread.start()
    try:
        while not stop.is_set():
            mono=time.monotonic()
            if mono>=next_registry and kind=='news':
                try: refresh()
                except Exception: LOG.exception('Registry refresh failed')
                next_registry=mono+3600
            if mono-last_sub>=1:
                try: rows=active()
                except Exception: LOG.warning('Subscription refresh failed; cached active list retained')
                last_sub=mono
            active_symbols={r['symbol'] for r in rows}
            wanted_preview={r['symbol'] for r in rows if r['leased']}
            with cache_lock:
                for symbol in list(cache):
                    if symbol not in active_symbols: cache.pop(symbol,None); last.pop(symbol,None)
            for symbol,(future,request,started,perf,was_urgent) in list(jobs.items()):
                if not future.done(): continue
                del jobs[symbol]; last[symbol]=mono; seen_request[symbol]=request
                try:
                    result=future.result()
                    if kind=='news':
                        status(symbol,kind,'FETCHED',str(len(result))+' RSS entries')
                        record('provider_news','provider-news-'+symbol,int(time.time()*1000),started,perf,input_count=len(result),output_count=len(result))
                    elif LIVE:
                        old=cache.get(symbol)
                        if old and result['timestamp_quality']=='fetch' and old['source']==result['source'] and old['price']==result['price']:
                            result['event_id']=old['event_id']; result['event_time']=old['event_time']
                        elif result['timestamp_quality']=='fetch':
                            result['event_id']=stable(result['event_id'],result['fetched_at'])
                        with cache_lock:
                            if symbol in active_symbols: cache[symbol]=result
                        status(symbol,kind,'LIVE_QUOTE',result['source'])
                        record('provider_stock','provider-stock-'+symbol,int(time.time()*1000),started,perf,input_count=1,output_count=1,source=result['source'])
                    elif symbol not in cache:
                        with cache_lock:
                            if symbol in active_symbols: cache[symbol]=Simulator(result,int(stable(run_id,symbol)[:12],16))
                        status(symbol,kind,'SIMULATING','start='+str(result.get('resume_price') or result['open']))
                        record('provider_stock','provider-stock-'+symbol,int(time.time()*1000),started,perf,input_count=1,output_count=1,source='previous-session OHLC')
                except Exception as exc:
                    status(symbol,kind,'UNAVAILABLE',type(exc).__name__)
                    record('provider_'+kind,'provider-'+kind+'-'+symbol,int(time.time()*1000),started,perf,status='FAILED',error=type(exc).__name__)
            interval=NEWS_INTERVAL if kind=='news' else float(os.getenv('LIVE_POLL_SECONDS','10')) if LIVE else 86400
            # Cap queued fetches: prioritize new requests over scheduled refresh.
            for row in sorted(rows,key=lambda r:(r['leased'],r['requested_at']),reverse=True):
                sym=row['symbol']; request=row['requested_at']
                urgent=row['leased'] and (sym not in seen_request or request>seen_request[sym])
                if sym in jobs or (not urgent and mono-last.get(sym,-1e9)<interval): continue
                if kind=='stock' and not LIVE and sym in cache: continue
                if not urgent and sum(not j[4] for j in jobs.values())>=4: continue
                if urgent and sum(j[4] for j in jobs.values())>=2: continue
                pool=priority if urgent else normal
                future=pool.submit(fetch_news,row,urgent) if kind=='news' else pool.submit(fetch_stock,row)
                jobs[sym]=(future,request,now(),time.perf_counter(),urgent)
            if mono-last_clock>=10:
                t=now().isoformat()
                out.put(topic,[dict(kind=kind,symbol='__CLOCK__',event_id=stable(run_id,t),article_id=stable(run_id,t),event_time=t,published_at=t,fetched_at=t,control=True,mode=MODE)])
                last_clock=mono
            stop.wait(.02 if kind=='stock' else .1)
    finally:
        normal.shutdown(wait=False,cancel_futures=True); priority.shutdown(wait=False,cancel_futures=True)
        stop.set()
        if feed_pool is not None:
            feed_pool.shutdown(wait=True,cancel_futures=True)
        if verification is not None:
            verification.shutdown(wait=True,cancel_futures=True)
        if ticker_thread: ticker_thread.join(timeout=12)
        sender.join(timeout=15)
def main():
    p=argparse.ArgumentParser(); p.add_argument('kind',choices=['stock','news']); a=p.parse_args()
    log_setup(); stop=threading.Event()
    for sig in (signal.SIGINT,signal.SIGTERM)+((signal.SIGBREAK,) if hasattr(signal,'SIGBREAK') else ()): signal.signal(sig,lambda *_:stop.set())
    run(a.kind,stop)
if __name__=='__main__': main()
