"""Small crash-safe JSONL outbox shared by FinTel producers.
Records are deleted only after the broker acknowledges them.
"""
from __future__ import annotations
import json, os, threading, time, uuid
from pathlib import Path

class DurableOutbox:
    def __init__(self, directory, name='events'):
        self.directory = Path(directory); self.directory.mkdir(parents=True, exist_ok=True)
        self.pending = self.directory / f'{name}.pending.jsonl'
        self.lock = threading.Lock()

    def enqueue(self, event, event_id=None):
        item = {'event_id': event_id or event.get('event_id') or uuid.uuid4().hex,
                'created_at': time.time(), 'event': event}
        line = json.dumps(item, ensure_ascii=False, default=str)
        with self.lock:
            with self.pending.open('a', encoding='utf-8') as f:
                f.write(line + '\n'); f.flush(); os.fsync(f.fileno())
        return item['event_id']

    def enqueue_many(self, events):
        items=[]
        with self.lock:
            with self.pending.open('a', encoding='utf-8') as f:
                for event in events:
                    item={'event_id': event.get('event_id') or uuid.uuid4().hex,
                          'created_at': time.time(), 'event': event}
                    f.write(json.dumps(item,ensure_ascii=False,default=str)+'\n')
                    items.append(item['event_id'])
                f.flush(); os.fsync(f.fileno())
        return items

    def peek(self, limit=500):
        if not self.pending.exists(): return []
        out=[]
        with self.lock:
            with self.pending.open(encoding='utf-8') as f:
                for line in f:
                    if len(out) >= limit: break
                    try: out.append(json.loads(line))
                    except json.JSONDecodeError: continue
        return out

    def acknowledge(self, event_ids):
        ids=set(event_ids)
        if not ids or not self.pending.exists(): return
        tmp=self.pending.with_suffix('.tmp')
        with self.lock:
            with self.pending.open(encoding='utf-8') as src, tmp.open('w', encoding='utf-8') as dst:
                for line in src:
                    try: item=json.loads(line)
                    except json.JSONDecodeError: dst.write(line); continue
                    if item.get('event_id') not in ids: dst.write(line)
                dst.flush(); os.fsync(dst.fileno())
            os.replace(tmp, self.pending)

    def size(self): return len(self.peek(limit=10**9))
