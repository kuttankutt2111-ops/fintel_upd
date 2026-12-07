"""Market-first Streamlit presentation, rebuilt from the supplied HTML artifact."""
import sys,time,os
from html import escape
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from fintel_v6.common.db import query
from fintel_v6.common.nse import subscribe,renew
from fintel_v6.common.publisher import recent_limit
from fintel_v6.common.news import NON_NEWS_PATTERN
from fintel_v6.gold.provisional import current as provisional_window
from fintel_v6.common.settings import MODE,IST,now,ACTIVE_LIMIT
from fintel_v6.audit.summary import summarize
from fintel_v6.audit.log import record

st.set_page_config(page_title='FinTel | Market Intelligence',layout='wide')
st.html("""<style>
.stApp{background:#F5F7FA;color:#17263B;font-family:"Segoe UI",Arial,sans-serif}
.block-container{padding:1.25rem 2rem;max-width:1750px}
[data-testid="stVerticalBlock"]{gap:.55rem}
[data-testid="stHeader"]{background:transparent}
.fa{color:#17263B;font-family:"Segoe UI",Arial,sans-serif;font-size:14px}
.fa .hd{display:flex;justify-content:space-between;align-items:center;border-bottom:1px solid #DCE2E9;padding-bottom:8px}
.fa .logo{font-size:25px;font-weight:500;color:#163659}
.fa .sub{font-size:14px;color:#64748B;margin-left:10px}
.fa .card{background:#fff;border:1px solid #DCE2E9;border-radius:5px;padding:10px 12px;min-width:0}
.fa .m,.fa .cap{font-size:12px;color:#64748B}
.fa .v{font-size:24px;font-weight:500;color:#17263B}
.fa .g4{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin:8px 0}
.fa .g2{display:grid;grid-template-columns:minmax(0,7fr) minmax(0,3fr);gap:8px;margin:8px 0}
.fa .g2equal{grid-template-columns:repeat(2,minmax(0,1fr))}
.fa table{width:100%;border-collapse:collapse;font-size:13px}
.fa th{background:#F1F4F8;text-align:left;font-weight:500;color:#64748B;padding:7px 8px;border-bottom:1px solid #DCE2E9;position:sticky;top:0}
.fa td{padding:7px 8px;border-bottom:1px solid #EEF2F6;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:260px}
.fa .scroll{overflow-x:auto;min-width:0;max-width:100%;padding-bottom:5px;scrollbar-width:thin;scrollbar-color:#A9B8CA #F1F4F8}
.fa .scroll.bounded{overflow-y:scroll;scrollbar-gutter:stable}
.fa .scroll table{min-width:max-content}
.fa .scroll .nr{max-width:100%;overflow-wrap:anywhere}
.fa .market-panel .scroll table{min-width:0;table-layout:fixed}
.fa .market-panel .scroll td,.fa .market-panel .scroll th{white-space:normal;overflow-wrap:anywhere}
.st-key-market_overview_panel,.st-key-market_news_panel,.st-key-company_news_panel,.st-key-company_price_panel{min-width:0;scrollbar-width:thin;scrollbar-color:#A9B8CA #F1F4F8}
.fa .flat-panel{border:0;padding:0;background:transparent}
.fa .scroll::-webkit-scrollbar{width:9px;height:9px}
.fa .scroll::-webkit-scrollbar-thumb{background:#A9B8CA;border-radius:5px}
.fa .scroll::-webkit-scrollbar-track{background:#F1F4F8}.fa td:first-child{max-width:360px}.fa td a{white-space:normal;overflow-wrap:anywhere}.fa .nr .m{color:#475569}.fa .g2>.card{min-width:0;overflow:hidden}
.fa .pos{color:#16805D}.fa .neg{color:#C44444}.fa .neu{color:#A47725}
.fa .nr{padding:8px 0;border-bottom:1px solid #E4E9EF}.fa .nr:last-child{border:none}
.fa .nh{font-size:14px;font-weight:500;line-height:1.4;margin:3px 0}
.fa .ttl{font-size:15px;font-weight:600;margin-bottom:7px}
.fa a{color:#235C96;text-decoration:none}.fa a:hover{text-decoration:underline}
.fa .cap{margin:5px 0}.fa .status{display:flex;justify-content:space-between}
.fa .loading{display:inline-block;width:12px;height:12px;border:2px solid #DCE2E9;border-top-color:#235C96;border-radius:50%;animation:finspin .9s linear infinite;vertical-align:middle;margin-right:6px}
@keyframes finspin{to{transform:rotate(360deg)}}
[data-baseweb="tab-list"]{gap:6px}
[data-baseweb="tab"]{border:1px solid #DCE2E9;border-radius:14px;background:#fff;padding:4px 14px}
[data-baseweb="tab"][aria-selected="true"]{background:#235C96;color:white}
@media(max-width:850px){.fa .g2{grid-template-columns:1fr}.fa .g4{grid-template-columns:repeat(2,minmax(0,1fr))}}
</style>""")
@st.cache_data(ttl=120,show_spinner=False,max_entries=128)
def registry(q):
    pat='%'+q.strip()+'%'
    return query("""SELECT symbol,name FROM securities WHERE listed AND (symbol ILIKE %s OR name ILIKE %s)
        ORDER BY (upper(symbol)=upper(%s)) DESC,nifty50 DESC,symbol LIMIT 25""",(pat,pat,q.strip()))
@st.cache_data(ttl=2,show_spinner=False,max_entries=128)
def cached(sql,args=()): return query(sql,args)
def frame(rows):
    df=pd.DataFrame(rows)
    for c in df.columns:
        if c.endswith('_at') or c.endswith('_time') or c in ('window_start','window_end','bar_end','sample_at'):
            if not df.empty: df[c]=pd.to_datetime(df[c],utc=True,errors='coerce').dt.tz_convert(IST)
    return df
def table(rows):
    df=(rows if isinstance(rows,pd.DataFrame) else frame(rows)).copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c]=df[c].dt.strftime('%d %b %Y %H:%M:%S IST').fillna('—')
    st.dataframe(df,hide_index=True,width='stretch',column_config={'url':st.column_config.LinkColumn('Article',display_text='Open article')} if 'url' in df else None)
def fmt(v):
    return v.astimezone(IST).strftime('%d %b %H:%M:%S IST') if v is not None else '—'
def price(v):
    return f'₹{v:,.4f}' if v is not None else '—'
def chart_style(fig,h,key):
    fig.update_layout(height=h,template='plotly_white',uirevision=key,margin=dict(l=12,r=12,t=15,b=20),hovermode='closest')
    return fig

symbol=None
def search_mark(name,ready):
    measure=st.session_state.get('search_measure')
    if ready and measure and measure['symbol']==symbol and name not in measure['marks']:
        measure['marks'][name]=round((time.perf_counter()-measure['perf'])*1000,1)

def search_report():
    measure=st.session_state.get('search_measure')
    if not measure or measure['symbol']!=symbol:
        return
    required=('processed_price','price_chart','committed_news','provisional_correlation')
    pending=[k for k in required if k not in measure['marks']]
    elapsed=(time.perf_counter()-measure['perf'])*1000
    # SLA remains recorded in audit; status is shown beside the search controls.
    if not measure['reported'] and (not pending or elapsed>=10000):
        complete=max(measure['marks'].values()) if not pending else elapsed
        record('dynamic_search','browser-search-'+symbol,time.time_ns(),measure['started'],measure['perf'],
               status='SUCCESS' if not pending and complete<=10000 else 'SLA_MISSED',
               output_count=len(measure['marks']),component_ms=measure['marks'],pending=pending,
               complete_view_ms=complete if not pending else None,within_spec=not pending and complete<=10000)
        measure['reported']=True

def search_status():
    r=cached("""SELECT m.event_time,ps.status,
        EXISTS(SELECT 1 FROM classified_news n WHERE n.symbol=s.symbol AND n.silver_projected_at IS NOT NULL) AS classified
        FROM (SELECT %s::text AS symbol) s LEFT JOIN latest_market m USING(symbol)
        LEFT JOIN provider_status ps ON ps.symbol=s.symbol AND ps.kind='news'""",(symbol,))[0]
    fresh=r['event_time'] is not None and (now()-r['event_time']).total_seconds()<=30
    state=st.session_state.get('search_measure') or {}
    elapsed=max(0,time.perf_counter()-state.get('perf',time.perf_counter()))
    if not fresh or not r['classified']:
        message='Loading '+symbol+' market data…' if not fresh else 'Loading '+symbol+' news…'
        if elapsed<30:
            html(waiting(message))
        else:
            html('<div class="cap">'+h('Price updates delayed' if not fresh else 'No classified news available yet')+'</div>')

def keepalive():
    if time.monotonic()-st.session_state.get('last_renew',-1e9)>120:
        renew(symbol); st.session_state.last_renew=time.monotonic()

def h(v):
    return escape(str(v)) if v is not None else '—'
def number(v,kind=''):
    if v is None or pd.isna(v): return '—'
    if kind=='pct': return f'{v:+.2f}%'
    if kind=='score': return f'{v:+.3f}'
    if kind=='price': return f'{v:,.2f}'
    return f'{v:,}' if isinstance(v,int) else str(v)
def signed(v):
    return 'pos' if v is not None and v>0 else 'neg' if v is not None and v<0 else 'neu'
def sentiment(v):
    return {'positive':'pos','negative':'neg','neutral':'neu'}.get(v,'')
def link(row):
    url=str(row.get('url') or '')
    title=h(row.get('headline'))
    return f'<a href="{escape(url,quote=True)}" target="_blank" rel="noopener noreferrer">{title}</a>' if url.startswith(('https://','http://')) else title
def html(content):
    st.html('<div class="fa">'+content+'</div>')
def cards(items,equal=False):
    return '<div class="g4'+(' g2equal' if equal else '')+'">'+''.join(f'<div class="card"><div class="m">{h(label)}</div><div class="v {color}">{h(value)}</div></div>' for label,value,color in items)+'</div>'
def gridtable(title,headers,rows,height=420,flat=False,market=False):
    head=''.join('<th>'+h(x)+'</th>' for x in headers)
    body=''.join('<tr>'+''.join(f'<td class="{color}">{value}</td>' for value,color in row)+'</tr>' for row in rows)
    if not body: body=f'<tr><td colspan="{len(headers)}">No records available yet.</td></tr>'
    cls='card'+(' flat-panel' if flat else '')+(' market-panel' if market else '')
    scroll='scroll bounded' if height is not None else 'scroll'
    limit=f' style="max-height:{int(height)}px"' if height is not None else ''
    return f'<div class="{cls}"><div class="ttl">{h(title)}</div><div class="{scroll}"{limit}><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div></div>'
def cell(v): return (h(v),'')
def num(v,kind=''): return (h(number(v,kind)),signed(v) if kind=='pct' and v is not None else '')
def fetched_news(sym=None):
    # Old stored decisions remain intact. Filter generic pages at display time
    # as well, with fresh publications ahead of older context.
    return cached("""SELECT article_id,symbol,headline,publisher,url,published_at,
               coalesce(discovered_at,fetched_at) AS fetched_time,available_at,sentiment,score,
               silver_projected_at
        FROM classified_news WHERE silver_projected_at IS NOT NULL
          AND (%s::text IS NULL OR symbol=%s)
          AND published_at BETWEEN now()-interval '7 days' AND now()
          AND headline !~* %s
        ORDER BY (published_at>=now()-(%s*interval '1 hour')) DESC,
          coalesce(discovered_at,fetched_at) DESC,published_at DESC,article_id LIMIT 100""",
        (sym,sym,NON_NEWS_PATTERN,recent_limit(now())))

def news_panel(rows,title='Latest market news',flat=False):
    body=''
    for n in rows:
        label=n.get('sentiment')
        outcome=(f'<span class="{sentiment(label)}">● {h(label.title())} · {number(n.get("score"),"score")}</span>'
                 if label else '')
        old=n.get('published_at') is not None and (now()-n['published_at']).total_seconds()>recent_limit(now())*3600
        history=' · Earlier news' if old else ''
        body+=f'<div class="nr"><div class="m">{h(n.get("symbol"))} · {h(n.get("publisher"))}{history}</div><div class="nh">{link(n)}</div>{outcome}<div class="m">Published {fmt(n.get("published_at"))}<br>Fetched {fmt(n.get("fetched_time"))}</div></div>'
    return '<div class="card'+(' flat-panel' if flat else '')+'"><div class="ttl">'+h(title)+'</div><div>'+ (body or 'No classified news available yet.')+'</div></div>'
def status():
    runs=cached("SELECT status FROM pipeline_runs ORDER BY started_at DESC LIMIT 1")
    state=runs[0]['status'] if runs else 'NOT STARTED'
    warning=''
    if state!='RUNNING':
        label='Pipeline recovering · displayed values may be stale' if state=='RECOVERING' else 'Pipeline '+state.lower()+' · last available data'
        warning='<div class="neg" role="status">'+h(label)+'</div>'
    return warning+'<div class="status cap"><span></span><span>Updated '+fmt(now())+'</span></div>'
def freshness(at):
    if at is None: return 'Waiting for processed prices'
    age=max(0,(now()-at).total_seconds())
    return f'{age:.1f}s old' + (' · STALE' if age>30 else '')

def waiting(message):
    return '<div class="cap"><span class="loading" role="status" aria-label="Loading"></span>'+h(message)+'</div>'

def integrated_window_rows(sym):
    # Finalized Spark Gold takes precedence. Until the watermark passes,
    # show recent Silver-derived minute-bar aggregates explicitly as provisional.
    # No writes to Gold, no artificial timestamps and no carry-forward sentiment.
    return cached("""WITH params AS (
        SELECT %s::text AS symbol,now() AS as_of
    ), bounds AS (
        SELECT p.symbol,p.as_of,w.window_end,w.window_end-interval '5 minutes' AS window_start
        FROM params p CROSS JOIN LATERAL generate_series(
            date_trunc('minute',p.as_of)-interval '14 minutes',
            date_trunc('minute',p.as_of)+interval '1 minute',interval '1 minute') AS w(window_end)
    ), provisional AS (
        SELECT w.symbol,w.window_start,w.window_end,b.open,b.high,b.low,b.close,b.tick_count,
            100*(b.close/nullif(b.open,0)-1) AS change_pct,n.news_count,n.avg_sentiment,
            CASE WHEN w.window_end>w.as_of THEN 'In progress' ELSE 'Provisional' END AS state
        FROM bounds w
        CROSS JOIN LATERAL (
            SELECT (array_agg(open ORDER BY bar_start))[1] AS open,max(high) AS high,min(low) AS low,
                (array_agg(close ORDER BY bar_start DESC))[1] AS close,sum(tick_count)::bigint AS tick_count
            FROM market_bars b WHERE b.symbol=w.symbol
              AND b.bar_start>=w.window_start AND b.bar_start<w.window_end
              AND b.last_event_time<=w.as_of
        ) b
        CROSS JOIN LATERAL (
            SELECT count(*) AS news_count,avg(n.score) AS avg_sentiment
            FROM classified_news n WHERE n.symbol=w.symbol
              AND n.silver_projected_at IS NOT NULL AND n.silver_projected_at<=w.as_of
              AND n.published_at>=w.window_start AND n.published_at<w.window_end
              AND n.published_at<=w.as_of AND n.available_at<=w.as_of
              AND n.processed_at<=w.as_of
              AND coalesce(n.verified_at,n.discovered_at)<=w.as_of
              AND coalesce(n.verified_at,n.discovered_at)<=n.published_at+interval '10 minutes'
              AND n.timestamp_source IN ('RSS_REPORTED','PUBLISHER_VERIFIED')
        ) n
        WHERE b.tick_count>0 AND NOT EXISTS (
            SELECT 1 FROM gold_stock g WHERE g.symbol=w.symbol AND g.window_start=w.window_start
        )
    ), finalized AS (
        SELECT g.symbol,g.window_start,g.window_end,g.open,g.high,g.low,g.close,g.tick_count,
            100*(g.close/nullif(g.open,0)-1) AS change_pct,j.news_count,j.avg_sentiment,
            'Finalized' AS state
        FROM gold_stock g JOIN params p ON p.symbol=g.symbol
        LEFT JOIN gold_join j ON j.symbol=g.symbol AND j.window_start=g.window_start AND j.window_end=g.window_end
        ORDER BY g.window_end DESC LIMIT 50
    )
    SELECT * FROM (SELECT * FROM finalized UNION ALL SELECT * FROM provisional) q
    ORDER BY window_end DESC LIMIT 50""",(sym,))

def integrated_window_table(rows):
    def sentiment_cell(score):
        if score is None: return cell('No match')
        label='positive' if score>0 else 'negative' if score<0 else 'neutral'
        return (h(label.title()),sentiment(label))
    return gridtable('Integrated stock & news windows',
        ['Ticker','Window start (IST)','Window end (IST)','Open','High','Low','Close','Ticks','Return','News count','Sentiment','Score','Status'],
        [[cell(r['symbol']),cell(fmt(r['window_start'])),cell(fmt(r['window_end'])),
          num(r['open'],'price'),num(r['high'],'price'),num(r['low'],'price'),num(r['close'],'price'),
          cell(r['tick_count']),num(r['change_pct'],'pct'),cell(r['news_count']),
          sentiment_cell(r['avg_sentiment']),num(r['avg_sentiment'],'score'),cell(r['state'])] for r in rows],300)

def latest_news(sym=None):
    return cached("""SELECT symbol,headline,publisher,url,published_at,available_at,sentiment,score,timestamp_source,silver_projected_at
        FROM classified_news WHERE silver_projected_at IS NOT NULL AND (published_at>=now()-(%s*interval '1 hour') OR available_at>=now()-interval '24 hours')"""+
        (' AND symbol=%s' if sym else '')+' ORDER BY fetched_at DESC,silver_projected_at DESC LIMIT 20',
        (720,sym) if sym else (recent_limit(now()),))
def market():
    rows=cached("""WITH active AS (SELECT s.symbol FROM securities s JOIN subscriptions t USING(symbol)
      WHERE s.listed AND (s.nifty50 OR (t.active AND t.lease_until>now()))
      ORDER BY s.nifty50 DESC,t.requested_at DESC,s.symbol LIMIT """+str(ACTIVE_LIMIT)+""")
      SELECT a.symbol,m.price,100*(m.price/nullif(r.close,0)-1) AS day_pct,
      n.sentiment,n.score,m.event_time
      FROM active a LEFT JOIN latest_market m USING(symbol) LEFT JOIN reference_prices r USING(symbol)
      LEFT JOIN LATERAL(SELECT sentiment,score FROM classified_news WHERE symbol=a.symbol
        AND silver_projected_at IS NOT NULL AND published_at BETWEEN now()-(%s*interval '1 hour') AND now()
        AND headline !~* %s
        ORDER BY coalesce(discovered_at,fetched_at) DESC,published_at DESC LIMIT 1)n ON true ORDER BY a.symbol""",(recent_limit(now()),NON_NEWS_PATTERN))
    news=fetched_news()
    overview_rows=[[cell(r['symbol']),num(r['price'],'price'),
          (h(r['sentiment'].title() if r['sentiment'] else None),sentiment(r['sentiment'])),num(r['score'],'score')] for r in rows]
    alerts=cached("""WITH movement AS (
        SELECT symbol,(array_agg(open ORDER BY bar_start))[1] AS first_price,
        (array_agg(close ORDER BY bar_start DESC))[1] AS last_price,max(last_event_time) AS price_time
        FROM market_bars WHERE bar_start>=date_trunc('minute',now())-interval '4 minutes' GROUP BY symbol)
        SELECT m.symbol,100*(m.last_price/nullif(m.first_price,0)-1) AS change_pct,m.last_price,m.price_time,
        n.headline,n.url,n.sentiment,n.published_at FROM movement m
        LEFT JOIN LATERAL(SELECT headline,url,sentiment,published_at FROM classified_news
            WHERE symbol=m.symbol AND silver_projected_at IS NOT NULL
            AND published_at BETWEEN m.price_time-interval '24 hours' AND m.price_time AND available_at<=m.price_time
            AND headline !~* %s ORDER BY published_at DESC LIMIT 1)n ON true
        WHERE abs(100*(m.last_price/nullif(m.first_price,0)-1))>=0.1
        ORDER BY abs(100*(m.last_price/nullif(m.first_price,0)-1)) DESC LIMIT 20""",(NON_NEWS_PATTERN,))
    alert_rows=[[cell(r['symbol']),num(r['change_pct'],'pct'),num(r['last_price'],'price'),(link(r),''),cell(r['sentiment'])] for r in alerts]
    html(status()+cards([('Tracked securities',len(rows),''),('Positive sentiment',sum(r['sentiment']=='positive' for r in rows),'pos'),
       ('Negative sentiment',sum(r['sentiment']=='negative' for r in rows),'neg'),('Neutral sentiment',sum(r['sentiment']=='neutral' for r in rows),'neu')]))
    # Stable native scroll containers: equal width and height, independent
    # of the number of articles or securities. No pagination.
    left,right=st.columns(2,gap='small')
    with left:
        with st.container(height=460,border=True,key='market_overview_panel'):
            html(gridtable('Market overview',['Ticker','Price (₹)','Sentiment','Score'],overview_rows,height=None,flat=True,market=True))
    with right:
        with st.container(height=460,border=True,key='market_news_panel'):
            html(news_panel(news,flat=True))
    html(gridtable('Movement alerts (≥0.1%)',['Ticker','Move %','Price','Related news','Sentiment'],alert_rows))
def analytics(hours, follow=True):
    keepalive()
    latest=cached("""SELECT m.price,m.event_time,m.processed_at,g.window_end,g.close,g.win_pct
        FROM (SELECT %s::text AS symbol) s LEFT JOIN latest_market m USING(symbol)
        LEFT JOIN LATERAL(SELECT window_end,close,100*(close/nullif(open,0)-1) AS win_pct FROM gold_stock
        WHERE symbol=s.symbol ORDER BY window_end DESC LIMIT 1)g ON true""",(symbol,))[0]
    feed=fetched_news(symbol)
    news=feed
    article=next((n for n in news if (now()-n['published_at']).total_seconds()<=recent_limit(now())*3600),{})
    windows=integrated_window_rows(symbol)
    # Show the newest observed window, not a stale finalized window alone.
    current_window=windows[0] if windows else {}
    window_change=current_window.get('change_pct')
    window_label='5m change' if current_window.get('state')=='Finalized' else '5m change (provisional)'
    search_mark('processed_price',latest['event_time'] is not None and (now()-latest['event_time']).total_seconds()<=30)
    search_mark('committed_news',bool(news))
    html(status()+cards([('Latest processed price',('₹'+number(latest['price'],'price')) if latest['price'] is not None else '—',''),
       (window_label,number(window_change,'pct'),signed(window_change)),
       ('Latest news sentiment',str(article.get('sentiment') or '—').title(),sentiment(article.get('sentiment'))),
       ('FinBERT score',number(article.get('score'),'score'),'')])+
       ('<div class="cap">Price updates delayed · Last update: '+fmt(latest['event_time'])+'</div>' if latest['event_time'] and (now()-latest['event_time']).total_seconds()>30 else ''))
    # Query only the selected range. A stale observation remains visibly stale.
    anchor=now()
    if not follow and latest['event_time'] and (anchor-latest['event_time']).total_seconds()>30:
        anchor=latest['event_time']
    cutoff=anchor-pd.Timedelta(hours=hours)
    stock=frame(cached("""SELECT window_end AS event_time,close AS price FROM gold_stock
      WHERE symbol=%s AND window_end>=%s ORDER BY window_end DESC LIMIT 10100""",(symbol,cutoff.to_pydatetime() if hasattr(cutoff,'to_pydatetime') else cutoff)))
    live=frame(cached("""SELECT last_event_time AS event_time,close AS price FROM market_bars
      WHERE symbol=%s AND last_event_time>=%s ORDER BY last_event_time DESC LIMIT 10100""",(symbol,cutoff.to_pydatetime() if hasattr(cutoff,'to_pydatetime') else cutoff)))
    articles=cached("""SELECT n.headline,n.url,n.sentiment,n.score,n.published_at,n.available_at,n.timestamp_source,
      n.silver_projected_at,coalesce(n.discovered_at,n.fetched_at) AS fetched_at,
      p.price AS ref_price,p.event_time AS ref_time,
      100*(p5.price/nullif(p.price,0)-1) AS ret5,
      gw.window_start AS gold_window_start,gw.window_end AS gold_window_end,gw.integrated AS gold_integrated
      FROM classified_news n
      LEFT JOIN LATERAL(SELECT price,event_time FROM market_samples WHERE symbol=n.symbol
          AND sample_at BETWEEN date_trunc('second',n.published_at-interval '3 minutes') AND n.published_at
          AND event_time BETWEEN n.published_at-interval '3 minutes' AND n.published_at ORDER BY sample_at DESC LIMIT 1)p ON true
      LEFT JOIN LATERAL(SELECT price FROM market_samples WHERE symbol=n.symbol
          AND sample_at BETWEEN date_trunc('second',n.published_at+interval '5 minutes') AND n.published_at+interval '5 minutes 10 seconds'
          AND event_time BETWEEN n.published_at+interval '5 minutes' AND n.published_at+interval '5 minutes 10 seconds' ORDER BY sample_at LIMIT 1)p5 ON true
      LEFT JOIN LATERAL(SELECT g.window_start,g.window_end,
          EXISTS(SELECT 1 FROM gold_join j WHERE j.symbol=g.symbol
            AND j.window_start=g.window_start AND j.window_end=g.window_end) AS integrated
          FROM gold_stock g WHERE g.symbol=n.symbol
          AND g.window_end>n.published_at AND g.window_end<=n.published_at+interval '5 minutes'
          AND g.window_start<=n.published_at
          ORDER BY integrated DESC,g.window_end ASC LIMIT 1)gw ON true
      WHERE n.symbol=%s AND n.silver_projected_at IS NOT NULL
      AND n.published_at BETWEEN now()-interval '7 days' AND now()
      AND n.headline !~* %s
      ORDER BY (n.published_at>=now()-(%s*interval '1 hour')) DESC,
      coalesce(n.discovered_at,n.fetched_at) DESC,n.published_at DESC,n.article_id LIMIT 100""",(symbol,NON_NEWS_PATTERN,recent_limit(now())))
    # One observed price series; finalized Gold closes appear as distinct dots.
    samples=frame(cached("""SELECT event_time,price FROM (
        SELECT event_time,price FROM market_samples WHERE symbol=%s
        AND sample_at>=%s ORDER BY sample_at DESC LIMIT 1800
        ) q ORDER BY event_time""",(symbol,cutoff.replace(microsecond=0))))
    def clean_series(df):
        if df.empty: return pd.DataFrame(columns=['event_time','price'])
        df=df.dropna(subset=['event_time','price'])
        return df[(df.event_time>=cutoff)&(df.event_time<=anchor)].drop_duplicates('event_time',keep='last').sort_values('event_time')
    stock,live,samples=map(clean_series,(stock,live,samples))
    if not samples.empty and not live.empty:
        live=live[live.event_time<samples.event_time.min()]
    last=frame([{'event_time':latest['event_time'],'price':latest['price']}]) if latest['event_time'] and latest['price'] is not None else pd.DataFrame()
    series=clean_series(pd.concat([live,samples,last],ignore_index=True))
    # Preserve genuine gaps before thinning. A long selected range must not
    # manufacture gaps merely because rendered samples are farther apart.
    raw_series=series.copy()
    series['_segment']=series.event_time.diff().dt.total_seconds().gt(120).cumsum() if not series.empty else []
    if len(series)>2:
        span=(series.event_time.max()-series.event_time.min()).total_seconds()
        step=max(5,int(__import__('math').ceil(span/180/5))*5)
        bucketed=series.assign(_bucket=series.event_time.dt.floor(f'{step}s'))
        sampled=bucketed.drop_duplicates(['_segment','_bucket'],keep='last').drop(columns='_bucket')
        series=clean_series(pd.concat([sampled,series.drop_duplicates('_segment',keep='first'),series.tail(1)],ignore_index=True))
    fig=go.Figure()
    view_start=cutoff
    # Fit the beginning of available observations until the selected range fills.
    # Never fabricate history before subscription or during an outage.
    observed_starts=[df.event_time.min() for df in (raw_series,stock) if not df.empty]
    if observed_starts:
        first=min(observed_starts)
        view_start=max(cutoff,first-pd.Timedelta(seconds=5))
        if (anchor-view_start).total_seconds()<30:
            view_start=max(cutoff,anchor-pd.Timedelta(seconds=30))
    def clock(t): return pd.Timestamp(t).tz_convert(IST).tz_localize(None)
    if not series.empty:
        x=[];y=[];gx=[];gy=[];prior=None
        for row in series.rename(columns={'_segment':'segment_id'}).itertuples():
            at=clock(row.event_time)
            if prior is not None and row.segment_id!=prior[2]:
                x.append(None);y.append(None)
                gx.extend([prior[0],at,None]);gy.extend([prior[1],row.price,None])
            x.append(at);y.append(row.price);prior=(at,row.price,row.segment_id)
        fig.add_trace(go.Scatter(x=x,y=y,mode='lines+markers' if len(series)<=2 else 'lines',
            name='Processed price',line=dict(color='#2563A6',width=2.4,shape='linear'),
            marker=dict(size=5,color='#2563A6'),connectgaps=False,
            hovertemplate='₹%{y:,.2f}<br>%{x|%d %b %H:%M:%S} IST<extra>Processed price</extra>'))
        if gx:
            fig.add_trace(go.Scatter(x=gx,y=gy,mode='lines',name='Unobserved gap',
                line=dict(color='#94A3B8',width=1,dash='dot'),hoverinfo='skip',connectgaps=False))
        fig.add_trace(go.Scatter(x=[clock(series.event_time.iloc[-1])],y=[series.price.iloc[-1]],mode='markers',
            marker=dict(size=8,color='#2563A6',line=dict(color='white',width=1.5)),showlegend=False,
            hovertemplate='Latest ₹%{y:,.2f}<extra></extra>'))
    # Keep a small set of actual finalized closes; never overlay another price line.
    if not stock.empty:
        gold_points=stock[stock.event_time>=view_start]
        if len(gold_points)>6:
            stride=max(1,int(__import__('math').ceil(len(gold_points)/5)))
            gold_points=pd.concat([gold_points.iloc[::stride],gold_points.tail(1)]).drop_duplicates('event_time')
        if not gold_points.empty:
            fig.add_trace(go.Scatter(x=[clock(t) for t in gold_points.event_time],y=gold_points.price,mode='markers',
                name='5m close',marker=dict(symbol='diamond-open',color='#334155',size=7,line=dict(width=1.2)),
                hovertemplate='Finalized close ₹%{y:,.2f}<br>%{x|%H:%M:%S} IST<extra></extra>'))
    # At most six event markers. Group articles fetched in the same minute;
    # a dot represents the latest classified headline in its group.
    grouped={}
    for r in articles:
        if not r.get('fetched_at'): continue
        at=pd.Timestamp(r['fetched_at'])
        if not view_start<=at<=anchor: continue
        key=at.floor('min')
        grouped.setdefault(key,[]).append(r)
    visible_news=[]
    for _,items in sorted(grouped.items(),reverse=True)[:6]:
        r=dict(max(items,key=lambda a:a['fetched_at']))
        r['group_count']=len(items)
        r['marker_price']=None
        at=pd.Timestamp(r['fetched_at'])
        if not raw_series.empty:
            before=raw_series[raw_series.event_time<=at]
            if not before.empty:
                p=before.iloc[-1]
                if (at-p.event_time).total_seconds()<=15:
                    r['marker_price']=float(p.price)
        visible_news.append(r)
    for label,color in [('positive','#16805D'),('negative','#C44444'),('neutral','#A47725')]:
        matches=[r for r in visible_news if r['sentiment']==label]
        if not matches: continue
        for on_price in (True,False):
            selected=[r for r in matches if (r['marker_price'] is not None)==on_price]
            if not selected: continue
            fig.add_trace(go.Scatter(x=[clock(r['fetched_at']) for r in selected],
                y=[r['marker_price'] if on_price else .5 for r in selected],yaxis='y' if on_price else 'y2',
                mode='markers',name=label.title(),legendgroup=label,
                showlegend=on_price or not any(r['marker_price'] is not None for r in matches),
                marker=dict(color=color,size=10,line=dict(color='white',width=1.3)),
                text=[h(r['headline']) for r in selected],
                customdata=[[r['score'],fmt(r['published_at']),fmt(r['fetched_at']),r['group_count']] for r in selected],
                hovertemplate='%{text}<br>Score %{customdata[0]:.3f}<br>Published %{customdata[1]}<br>Fetched %{customdata[2]}<br>Articles in minute: %{customdata[3]}<extra>News event</extra>'))
    rail=any(r['marker_price'] is None for r in visible_news)
    revision=symbol+str(hours)+str(follow)
    fig.update_layout(height=440,template='plotly_white',paper_bgcolor='white',plot_bgcolor='white',
        margin=dict(l=64,r=20,t=58,b=54),font=dict(family='Segoe UI, Arial',size=12,color='#475569'),
        hovermode='closest',legend=dict(orientation='h',y=1.13,x=0,font=dict(size=11)),
        yaxis=dict(domain=[.16,1] if rail else [0,1],title='Price (₹)',tickformat=',.2f',gridcolor='#E8EDF3',fixedrange=follow,zeroline=False),
        yaxis2=dict(domain=[0,.10],range=[0,1],showticklabels=False,showgrid=False,zeroline=False,
            title='News',fixedrange=True,anchor='x',visible=rail),
        xaxis=dict(anchor='y2' if rail else 'y',title='Time (IST)',tickformat='%d %b %H:%M' if hours>=24 else '%H:%M',showgrid=False,showspikes=True,
            spikemode='across',spikedash='dot',fixedrange=follow),
        dragmode=False if follow else 'pan',uirevision=revision)
    fig.update_layout(xaxis_range=[clock(view_start),clock(anchor+pd.Timedelta(seconds=2))])
    if follow:
        if not series.empty or not stock.empty:
            parts=[p for p in (series.price,stock.price) if not p.empty]
            values=pd.concat(parts,ignore_index=True).dropna().astype(float) if parts else pd.Series(dtype=float)
            if not values.empty:
                lo,hi=float(values.min()),float(values.max())
                pad=max((hi-lo)*.18,abs(hi)*.001,.01)
                state=st.session_state.get('fintel_y_bounds')
                if state and state[0]==revision:
                    low,high=state[1:]
                    if lo<low: low=lo-pad
                    if hi>high: high=hi+pad
                else: low,high=lo-pad,hi+pad
                st.session_state.fintel_y_bounds=(revision,low,high)
                fig.update_layout(yaxis_range=[low,high])
    left,right=st.columns([7,3],gap='small')
    with left:
        with st.container(height=500,border=True,key='company_price_panel'):
            st.markdown('**'+symbol+' · Price movement & news events**')
            if not series.empty or not stock.empty or visible_news:
                st.plotly_chart(fig,width='stretch',key='price-news',
                    config={'scrollZoom':False,'displaylogo':False,'doubleClick':False if follow else 'reset','displayModeBar':not follow})
            else: html(waiting('Waiting for the first processed stock observation'))
    with right:
        with st.container(height=500,border=True,key='company_news_panel'):
            html(news_panel(feed,'Latest market news · '+symbol,flat=True))
    search_mark('price_chart',not series.empty and (now()-series.event_time.max()).total_seconds()<=30)
    provisional=provisional_window(symbol,now())
    search_mark('provisional_correlation',bool(provisional['ticks'] and provisional['articles'] and provisional['mean_sentiment'] is not None))
    html(gridtable('News and observed price reaction',['News headline','Sentiment','Score','5m return','Window (IST)','Published (IST)','Fetched (IST)'],
        [[(link(r),''),(h(r['sentiment']),sentiment(r['sentiment'])),num(r['score'],'score'),
          num(r['ret5'],'pct'),cell((fmt(r['gold_window_start'])+' – '+r['gold_window_end'].astimezone(IST).strftime('%H:%M:%S')+(' · Joined window' if r['gold_integrated'] else ' · Stock only')) if r['gold_window_end'] else '—'),cell(fmt(r['published_at'])),cell(fmt(r['fetched_at']))] for r in articles],300)+
        '')
    with st.expander('Integrated 5-minute windows',expanded=True):
        html(integrated_window_table(windows))
    search_report()
@st.cache_data(ttl=10,show_spinner=False,max_entries=8)
def cached_summary(rid): return summarize(rid)

def audit():
    totals=cached("""SELECT (SELECT count(DISTINCT symbol) FROM latest_market) AS tickers,
        (SELECT count(DISTINCT article_id) FROM classified_news WHERE silver_projected_at IS NOT NULL) AS articles,
        (SELECT count(*) FROM batch_audit) AS batches,(SELECT count(*) FROM alerts) AS alerts,
        (SELECT count(*) FROM gold_stock) AS stock_windows,(SELECT count(*) FROM gold_join) AS integrated""")[0]
    run=cached('SELECT run_id,status FROM pipeline_runs ORDER BY started_at DESC LIMIT 1')
    rid=run[0]['run_id'] if run else ''
    inputs=cached("""SELECT coalesce(sum(input_count) FILTER(WHERE stage='bronze_stock'),0) AS ticks,
        coalesce(sum(input_count) FILTER(WHERE stage='bronze_news'),0) AS news FROM batch_audit WHERE run_id=%s""",(rid,))[0]
    stages=cached("""SELECT stage,count(*) AS batches,sum(input_count) AS inputs,sum(output_count) AS outputs,
        count(*) FILTER(WHERE status='FAILED') AS failures,
        round((percentile_cont(.95) WITHIN GROUP(ORDER BY duration_ms)/1000)::numeric,3) AS p95_s,
        round((max(duration_ms)/1000)::numeric,3) AS max_s,
        count(*) FILTER(WHERE input_count>0 AND duration_ms>=2000) AS over2
        FROM batch_audit WHERE run_id=%s GROUP BY stage ORDER BY stage""",(rid,))
    all_stats=cached_summary(rid) if rid else []
    by_stage={r['stage']:r for r in stages}
    gold_summary=[]
    for stage in ('gold_stock','gold_news','gold_join'):
        r=by_stage.get(stage)
        if r:
            gold_summary.append([cell(stage),cell('FAILURES' if r['failures'] else 'SUCCESS'),cell(r['batches']),cell(r['inputs']),cell(r['p95_s'])])
        else:
            gold_summary.append([cell(stage),cell('No batch recorded'),cell(0),cell(None),cell(None)])
    html(status()+cards([('Tickers processed',totals['tickers'],''),('Distinct news articles',totals['articles'],''),
        ('Audit batches',totals['batches'],''),('Alerts generated',totals['alerts'],'')])+
        cards([('Reported tick inputs',inputs['ticks'],''),('Reported news inputs',inputs['news'],'')],True)+
        gridtable('Gold processing summary · current run',['Job name','Status','Batches','Input rows','P95 (s)'],gold_summary,180)+
        gridtable('PostgreSQL Gold table counts',['Gold table','Total rows'],[[cell(k),cell(totals[v])] for k,v in
        [('stock_windows','stock_windows'),('classified_news distinct articles','articles'),('integrated','integrated'),('alerts','alerts'),('audit','batches')]],220)+
        gridtable('Layer processing latency · current run',['Stage','Batches','P95 (s)','Max (s)','≥2s','Failures'],
        [[cell(r['stage']),cell(r['batches']),cell(r['p95_s']),cell(r['max_s']),cell(r['over2']),cell(r['failures'])] for r in stages],360))
    with st.expander('Detailed batch audit'):
        table(cached("""SELECT audit_id,run_id,query_id,batch_id,stage,status,input_count,output_count,late_records,
          started_at,completed_at,duration_ms,details FROM batch_audit WHERE run_id=%s ORDER BY audit_id DESC LIMIT 200""",(rid,)))

    st.markdown('**Current run · layer timings in seconds**')
    table(all_stats)

html('<div class="hd"><div><span class="logo">FinTel</span><span class="sub">Market Intelligence</span></div><div><strong class="'+('neu' if MODE=='sim' else 'pos')+'">● '+('SIMULATED MARKET' if MODE=='sim' else 'LIVE MARKET')+'</strong></div></div>')
nav,control=st.columns([7,3])
with nav:
    page=st.segmented_control('Navigation',['Dashboard','Analytics','Audit'],default='Dashboard',label_visibility='collapsed')
with control:
    refresh=st.toggle('Auto-refresh',value=True)
interval='2s' if refresh else None
if page=='Analytics':
    left,right=st.columns([4,6])
    with left:
        q=st.text_input('Company search',placeholder='Search any NSE ticker or name')
        matches=registry(q) if q.strip() else cached('SELECT symbol,name FROM securities WHERE listed AND nifty50 ORDER BY symbol')
        options={r['symbol']:r['symbol']+' · '+r['name'] for r in matches}
        exact=q.strip().upper()
        if exact in options: selected=exact
        else: selected=st.selectbox('Company',list(options),format_func=options.get,index=None,key='company_'+q)
        if selected:
            symbol=selected
            if st.session_state.get('activated')!=symbol:
                started,perf=now(),time.perf_counter()
                with st.spinner('Subscribing to '+symbol+'…'):
                    subscribe(symbol)
                st.session_state.activated=symbol
                st.session_state.search_measure=dict(symbol=symbol,started=started,perf=perf,marks={},reported=False)
                st.session_state.last_renew=time.monotonic()
    with right:
        choice=st.segmented_control('Range',['15M','30M','1H','1D','1W'],default='15M',key='analytics_range')
        follow=st.toggle('Follow latest',value=True)
    if symbol:
        @st.fragment(run_every=interval)
        def analytics_panel():
            search_status()
            analytics({'15M':.25,'30M':.5,'1H':1,'1D':24,'1W':168}.get(choice,24),follow)
        analytics_panel()
    else: st.caption('Select a company to see its analytics.')
elif page=='Audit':
    @st.fragment(run_every='5s' if refresh else None)
    def audit_panel(): audit()
    audit_panel()
else:
    @st.fragment(run_every=interval)
    def market_panel(): market()
    market_panel()

