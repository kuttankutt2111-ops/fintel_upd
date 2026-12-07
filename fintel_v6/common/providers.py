"""Provider observations are not exchange trades. HTTP fallbacks are bounded."""
import os, math, hashlib, json, logging, random
from datetime import datetime, timedelta, timezone
from urllib.parse import quote
import requests
from .settings import now,IST,parse_time
from .db import query,execute
LOG=logging.getLogger(__name__)
def stable(*parts):
    return hashlib.sha256(json.dumps(parts,sort_keys=True,default=str).encode()).hexdigest()
def yahoo(symbol,interval='1m',range_='1d'):
    r=requests.get('https://query1.finance.yahoo.com/v8/finance/chart/'+quote(symbol+'.NS',safe=''),
        params={'interval':interval,'range':range_},headers={'User-Agent':'Mozilla/5.0'},timeout=(2,4))
    r.raise_for_status()
    return r.json()['chart']['result'][0]
def reference(symbol):
    today=now().astimezone(IST).date()
    cached=query('SELECT * FROM reference_prices WHERE symbol=%s',(symbol,))
    if cached and cached[0]['fetched_at'].astimezone(IST).date()==today:
        return cached[0]
    j=yahoo(symbol,'1d','10d'); q=j['indicators']['quote'][0]
    vals=[(datetime.fromtimestamp(t,IST).date(),float(o),float(c)) for t,o,c in zip(j['timestamp'],q['open'],q['close'])
          if o and c and datetime.fromtimestamp(t,IST).date()<today]
    if not vals: raise ValueError('No previous completed session')
    d,o,c=vals[-1]; fetched=now()
    execute("""INSERT INTO reference_prices VALUES(%s,%s,%s,%s,%s) ON CONFLICT(symbol)
        DO UPDATE SET session_date=excluded.session_date,open=excluded.open,close=excluded.close,fetched_at=excluded.fetched_at""",(symbol,d,o,c,fetched))
    return dict(symbol=symbol,session_date=d,open=o,close=c,fetched_at=fetched)
def valid_price(p):
    p=float(p)
    if not math.isfinite(p) or p<=0: raise ValueError('invalid market price')
    return p
def observation(symbol,p,source,event_time=None,volume=None,volume_kind='unknown'):
    t=now(); p=valid_price(p)
    if event_time is not None:
        event_time=parse_time(event_time)
    # Missing provider timestamp: fetched time is explicitly a quote observation,
    # never an exchange trade timestamp. Repeated same-price snapshots dedup.
    identity=stable(symbol,source,event_time.isoformat() if event_time else None,p,volume)
    return dict(kind='stock',symbol=symbol,event_id=identity,price=p,volume=volume,volume_kind=volume_kind,
        event_time=(event_time or t).isoformat(),fetched_at=t.isoformat(),source=source,
        timestamp_quality='provider' if event_time else 'fetch',mode='live',control=False)
def indian(row):
    key=os.getenv('INDIANAPI_KEY','')
    if not key: raise ValueError('IndianAPI key absent')
    r=requests.get(os.getenv('INDIANAPI_URL','https://stock.indianapi.in/stock'),
        params={'name':row['name']},headers={'X-Api-Key':key},timeout=(2,3))
    r.raise_for_status()
    j=r.json()
    return observation(row['symbol'],j['currentPrice']['NSE'],'IndianAPI')
def yahoo_quote(row):
    j=yahoo(row['symbol']); m=j['meta']
    t=m.get('regularMarketTime')
    return observation(row['symbol'],m['regularMarketPrice'],'Yahoo Finance',
        datetime.fromtimestamp(t,timezone.utc).isoformat() if t else None)
def economic(row):
    ids={'RELIANCE':'13215','TCS':'8345','INFY':'10960','HDFCBANK':'9195','ICICIBANK':'9194','TATASTEEL':'12902','SBIN':'11984','ITC':'13554','SUNPHARMA':'9134','BHARTIARTL':'2718'}
    ids.update(json.loads(os.getenv('ET_COMPANY_IDS','{}')))
    endpoint=os.getenv('ET_COMPANY_URL','https://marketservices.indiatimes.com/marketservices/company')
    if not endpoint or row['symbol'] not in ids: raise ValueError('ET mapping absent')
    r=requests.get(endpoint,params={'companyid':ids[row['symbol']],'companytype':'equity'},
        headers={'User-Agent':'Mozilla/5.0'},timeout=(2,3))
    r.raise_for_status()
    d=r.json()['nse']
    # Do not assume timezone for arbitrary provider timestamp strings.
    t=d.get('updatedDateTime')
    try: t=parse_time(t).isoformat()
    except (ValueError,TypeError): t=None
    return observation(row['symbol'],d['current'],'Economic Times',t)
def live_quote(row):
    errors=[]
    for fn in (indian,yahoo_quote,economic):
        try: return fn(row)
        except Exception as exc: errors.append(fn.__name__+':'+type(exc).__name__)
    raise RuntimeError('; '.join(errors))
class Simulator:
    def __init__(self,ref,seed):
        self.price=valid_price(ref.get('resume_price') or ref['open'])
        self.first=True
        self.rng=random.Random(seed)
        self.sigma=float(os.getenv('SIM_VOLATILITY','.35'))
        self.drift=max(-.3,min(.3,math.log(ref['close']/ref['open'])))
    def next(self,symbol,run,seq,t):
        # dt in trading years, 0.1 s. Optional accelerated demo volatility.
        dt=.1/(252*375*60)
        if self.first:
            self.first=False  # first actual emitted observation is the starting price
        else:
            self.price*=math.exp((self.drift-.5*self.sigma**2)*dt+self.sigma*math.sqrt(dt)*self.rng.gauss(0,1))
        return dict(kind='stock',symbol=symbol,event_id=stable(run,symbol,seq),price=round(self.price,4),
            volume=self.rng.randint(1,1000),volume_kind='trade',event_time=t.isoformat(),fetched_at=t.isoformat(),
            source='GBM simulated',timestamp_quality='simulated',mode='sim',control=False)
