"""Search-to-subscription bridge used by Streamlit; no extra API terminal required."""
from __future__ import annotations
import json, os, re, tempfile
from datetime import datetime, timezone
from pathlib import Path
from Market_ticker.dynamic_subscriptions import load_registry, subscribe

ROOT=Path(__file__).resolve().parents[1]
QUEUE=ROOT/'v6'/'runtime'/'immediate_news_search.jsonl'

def resolve_company(query):
    q=(query or '').strip().lower()
    if not q: raise ValueError('Enter a company name or NSE ticker.')
    registry=load_registry()
    exact=[]
    for symbol,item in registry.items():
        if q in {symbol.lower(),symbol.lower().removesuffix('.ns'),item['name'].lower()}:
            exact.append((symbol,item))
    if not exact:
        matches=[(s,i) for s,i in registry.items() if q in s.lower() or q in i['name'].lower()]
        if len(matches)==1: exact=matches
        elif len(matches)>1: raise ValueError('More than one company matched: '+', '.join(s for s,_ in matches[:10])+'. Enter a more specific name or ticker.')
    if not exact: raise ValueError(f'{query!r} is not in security_master.csv. Add and verify its NSE symbol first.')
    return exact[0]

def submit_company_search(query, ttl_hours=24):
    symbol,item=resolve_company(query)
    subscribe(symbol,ttl_hours=ttl_hours,reason='dashboard_search')
    QUEUE.parent.mkdir(parents=True,exist_ok=True)
    request={'symbol':symbol,'company_name':item['name'],'requested_at':datetime.now(timezone.utc).isoformat()}
    with QUEUE.open('a',encoding='utf-8') as f: f.write(json.dumps(request)+'\n'); f.flush(); os.fsync(f.fileno())
    return request
