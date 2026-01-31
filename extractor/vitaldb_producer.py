import os, time, json
import numpy as np
import pandas as pd
from confluent_kafka import Producer
import vitaldb

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "vitals_raw")
SPEEDUP = float(os.getenv("SPEEDUP", "10.0"))
CASEID = int(os.getenv("CASEID", "1"))

# よく使うトラック（存在しない場合もあるので try/except で落とさない）
TRACKS = {
    "art_sbp": "Solar8000/ART_SBP",
    "art_mbp": "Solar8000/ART_MBP",
    "art_dbp": "Solar8000/ART_DBP",
    "hr":      "Solar8000/HR",
    "spo2":    "Solar8000/PLETH_SPO2",
}

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        pass

def main():
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    print(f"[producer] bootstrap={BOOTSTRAP} topic={RAW_TOPIC} caseid={CASEID} speedup={SPEEDUP}")

    # VitalDB: case データロード
    # 返還: DataFrame index=sec (float), columns=tracks
    cols = []
    for k, tname in TRACKS.items():
        cols.append((k, tname))

    # vitaldb.load_case: 複数のトラックを一度にロード可能
    try:
        df = vitaldb.load_case(CASEID, [t for _, t in cols])
    except Exception as e:
        raise SystemExit(f"Failed to load VitalDB case={CASEID}: {e}")

    # カラム名マッピング
    rename = {t: k for k, t in cols}
    df = df.rename(columns=rename)

    # time indexを明示的に列として
    df = df.reset_index().rename(columns={"index": "t_sec"})

    # NaN値が多いポイントはそのまま送信するが、Flink/Indexerがmissing_rateを確認できるようにする
    # メッセージのタイムスタンプを「仮想エポック」とするため、開始時刻をnowに設定する
    start_wall = time.time()
    start_t = float(df["t_sec"].iloc[0])

    for i, row in df.iterrows():
        t_sec = float(row["t_sec"])
        # 仮想イベント時間: now + (t_sec - start_t)/SPEEDUP
        target_wall = start_wall + (t_sec - start_t) / SPEEDUP
        while time.time() < target_wall:
            time.sleep(0.001)

        msg = {
            "caseid": CASEID,
            "t": target_wall,  # epoch seconds (event-time)
            "art_sbp": None if pd.isna(row.get("art_sbp")) else float(row["art_sbp"]),
            "art_mbp": None if pd.isna(row.get("art_mbp")) else float(row["art_mbp"]),
            "art_dbp": None if pd.isna(row.get("art_dbp")) else float(row["art_dbp"]),
            "hr":      None if pd.isna(row.get("hr")) else float(row["hr"]),
            "spo2":    None if pd.isna(row.get("spo2")) else float(row["spo2"]),
        }

        p.produce(RAW_TOPIC, json.dumps(msg).encode("utf-8"), callback=delivery_report)
        if i % 500 == 0:
            p.flush(1)

    p.flush(10)
    print("[producer] done")

if __name__ == "__main__":
    main()
