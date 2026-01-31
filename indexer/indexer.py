import os, json, asyncio
from datetime import datetime
from confluent_kafka import Consumer
from sqlalchemy import text

from db import engine, UPSERT_SQL
from ollama_embed import embed

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("WINDOW_TOPIC", "vitals_windows")

def to_embed_text(win: dict) -> str:
    s = win.get("stats", {})
    q = win.get("quality", {})
    w = win.get("window", {})
    def f(path, default="null"):
        cur = win
        for p in path.split("."):
            cur = cur.get(p, {})
        return cur if cur != {} else default
    # 텍스트화(검색에 강함)
    return (
      f"Window {w.get('start')} - {w.get('end')}. "
      f"MBP last={s.get('mbp',{}).get('last')} mean={s.get('mbp',{}).get('mean')} min={s.get('mbp',{}).get('min')}. "
      f"HR last={s.get('hr',{}).get('last')} mean={s.get('hr',{}).get('mean')} min={s.get('hr',{}).get('min')}. "
      f"SpO2 last={s.get('spo2',{}).get('last')} mean={s.get('spo2',{}).get('mean')} min={s.get('spo2',{}).get('min')}. "
      f"missing_rate={q.get('missing_rate')} n={win.get('n')}."
    )

def parse_iso(ts: str) -> datetime:
    # e.g. 2026-01-29T12:34:56Z
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))

async def handle(msg_value: str):
    win = json.loads(msg_value)
    caseid = int(win["caseid"])
    wstart = parse_iso(win["window"]["start"])
    wend   = parse_iso(win["window"]["end"])

    txt = to_embed_text(win)
    vec = await embed(txt)

    # pgvector expects array format as string like '[1,2,3]'
    vec_str = "[" + ",".join(f"{x:.8f}" for x in vec) + "]"

    with engine.begin() as conn:
        conn.execute(UPSERT_SQL, {
            "caseid": caseid,
            "window_start": wstart,
            "window_end": wend,
            "features_json": json.dumps(win, ensure_ascii=False),
            "embedding": vec_str
        })

async def main():
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "indexer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True
    })
    c.subscribe([TOPIC])
    print(f"[indexer] consuming {TOPIC} from {BOOTSTRAP}")

    loop = asyncio.get_event_loop()
    while True:
        msg = c.poll(1.0)
        if msg is None:
            await asyncio.sleep(0.1)
            continue
        if msg.error():
            print("[indexer] error:", msg.error())
            continue
        try:
            await handle(msg.value().decode("utf-8"))
        except Exception as e:
            print("[indexer] failed:", e)

if __name__ == "__main__":
    asyncio.run(main())
