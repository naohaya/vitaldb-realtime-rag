import json
from db import engine, SEARCH_SQL
from ollama_embed import embed
from prompt_templates import build_prompt

def window_to_text(win: dict) -> str:
    s = win.get("stats", {})
    q = win.get("quality", {})
    w = win.get("window", {})
    return (
      f"Case: {win.get('caseid')}\n"
      f"Time range: {w.get('start')} - {w.get('end')}\n"
      f"MBP last={s.get('mbp',{}).get('last')} mean={s.get('mbp',{}).get('mean')} min={s.get('mbp',{}).get('min')}\n"
      f"HR  last={s.get('hr',{}).get('last')} mean={s.get('hr',{}).get('mean')} min={s.get('hr',{}).get('min')}\n"
      f"SpO2 last={s.get('spo2',{}).get('last')} mean={s.get('spo2',{}).get('mean')} min={s.get('spo2',{}).get('min')}\n"
      f"Data quality: missing_rate={q.get('missing_rate')} n={win.get('n')}\n"
    )

def row_to_block(row) -> str:
    # row.features_json is already jsonb -> python dict if SQLAlchemy returns as str, parse it
    features = row["features_json"]
    if isinstance(features, str):
        features = json.loads(features)
    return window_to_text(features)

async def generate_prompt(win: dict, k: int, question: str) -> dict:
    current_text = window_to_text(win)
    qvec = await embed(current_text)
    qvec_str = "[" + ",".join(f"{x:.8f}" for x in qvec) + "]"

    with engine.begin() as conn:
        rows = conn.execute(SEARCH_SQL, {"qvec": qvec_str, "k": k}).mappings().all()

    blocks = [row_to_block(r) + f"distance={r['dist']:.6f}" for r in rows]
    prompt = build_prompt(current_text=current_text, retrieved_blocks=blocks, question=question)
    return {"prompt": prompt, "retrieved": rows}
