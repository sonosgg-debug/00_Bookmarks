#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
KOFIA 공식 3대 증시자금동향 보강 동기화 (Local PC -> Oracle Server 1)
===============================================================================
- 역할: 한국 IP인 로컬 PC에서 금융투자협회(freesis.kofia.or.kr) 공식 3대 지표
        (고객예탁금, 신용공여잔고, 위탁매매 미수금 대비 실제 반대매매금액)를 수집하여
        1) 로컬 SQLite DB(krx_market_cache.db)와
        2) 오라클 제1서버 중앙 DB(/home/ubuntu/apps/data/krx_market_cache.db)에
        source='KOFIA'로 자동 UPSERT 보정합니다.
- 특징:
  * 제1서버가 18:30에 네이버 증권(source='NAVER')으로 임시 선반영해 둔 날짜를
    로컬 PC 가동 시 금투협 공식 3종 수치(반대매매 포함)로 깔끔하게 덮어쓰기 보정.
  * 최근 45일(약 30영업일)을 한 번에 조회하므로 PC를 며칠간 꺼두었더라도 자동 일괄 보정.
  * Windows 작업 스케줄러(pythonw.exe) 무창 백그라운드 실행 완벽 지원.
===============================================================================
"""

import argparse
import base64
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

KST = timezone(timedelta(hours=9))
ROOT_DIR = Path(__file__).resolve().parent.parent.parent
KEY_FILE = ROOT_DIR / "00 API Key" / "ssh-key-2026-10-24.key"
LOCAL_DB_FILE = ROOT_DIR / "00 Bookmarks" / "data" / "krx_market_cache.db"
LOG_FILE = Path(__file__).resolve().parent / "kofia_sync.log"

HOST_IP = "168.110.38.90"
USER = "ubuntu"
REMOTE_DB_FILE = "/home/ubuntu/apps/data/krx_market_cache.db"

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS kofia_market_funds (
    date TEXT PRIMARY KEY,
    deposit_eok REAL,
    credit_eok REAL,
    credit_ratio REAL,
    liquidation_eok REAL,
    source TEXT DEFAULT 'KOFIA',
    updated_at TEXT
);
"""


def log(msg: str):
    ts = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    try:
        print(line)
    except Exception:
        pass
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def fetch_kofia_official(days: int = 45):
    """
    금융투자협회 FreeSIS 공식 API 호출 (총 2회 요청으로 3대 지표 전부 획득):
      - STATSCU0100000060BO: 고객예탁금(TMPV2) + 실제 반대매매금액(TMPV6)
      - STATSCU0100000070BO: 신용공여잔고 합계(TMPV2)
    단위: 백만원 -> 억원 (* 0.01)
    """
    now = datetime.now(KST)
    start_str = (now - timedelta(days=days)).strftime("%Y%m%d")
    end_str = (now + timedelta(days=1)).strftime("%Y%m%d")

    url = "https://freesis.kofia.or.kr/meta/getMetaDataList.do"
    headers = {
        "Content-Type": "application/json; charset=UTF-8",
        "Referer": "https://freesis.kofia.or.kr/stat/FreeSIS.do",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
        "X-Requested-With": "XMLHttpRequest",
    }

    dep_map = {}
    liq_map = {}
    cred_map = {}

    # 1) 예탁금 + 반대매매 (STATSCU0100000060BO 1회 호출로 동시 추출)
    r1 = requests.post(
        url,
        headers=headers,
        json={
            "dmSearch": {
                "tmpV40": "1000000",
                "tmpV41": "1",
                "tmpV1": "D",
                "tmpV45": start_str,
                "tmpV46": end_str,
                "OBJ_NM": "STATSCU0100000060BO",
            }
        },
        timeout=15,
    )
    r1.raise_for_status()
    for it in r1.json().get("ds1", []):
        raw_d = str(it.get("TMPV1", "")).strip()
        if len(raw_d) == 8:
            d_fmt = f"{raw_d[:4]}-{raw_d[4:6]}-{raw_d[6:8]}"
            dep_val = it.get("TMPV2")
            liq_val = it.get("TMPV6")
            if dep_val is not None:
                dep_map[d_fmt] = round(float(dep_val) * 0.01, 2)
            if liq_val is not None:
                liq_map[d_fmt] = round(float(liq_val) * 0.01, 2)

    # 2) 신용공여잔고 (STATSCU0100000070BO)
    r2 = requests.post(
        url,
        headers=headers,
        json={
            "dmSearch": {
                "tmpV40": "1000000",
                "tmpV41": "1",
                "tmpV1": "D",
                "tmpV45": start_str,
                "tmpV46": end_str,
                "OBJ_NM": "STATSCU0100000070BO",
            }
        },
        timeout=15,
    )
    r2.raise_for_status()
    for it in r2.json().get("ds1", []):
        raw_d = str(it.get("TMPV1", "")).strip()
        if len(raw_d) == 8:
            d_fmt = f"{raw_d[:4]}-{raw_d[4:6]}-{raw_d[6:8]}"
            cred_val = it.get("TMPV2")
            if cred_val is not None:
                cred_map[d_fmt] = round(float(cred_val) * 0.01, 2)

    all_dates = sorted(set(dep_map.keys()) | set(cred_map.keys()) | set(liq_map.keys()))
    rows = []
    for d in all_dates:
        dep = dep_map.get(d)
        cred = cred_map.get(d)
        liq = liq_map.get(d)
        if dep is None and cred is None and liq is None:
            continue
        ratio = round((cred / dep) * 100.0, 2) if (dep and dep > 0 and cred is not None) else None
        rows.append({
            "date": d,
            "deposit_eok": dep,
            "credit_eok": cred,
            "credit_ratio": ratio,
            "liquidation_eok": liq,
        })
    return rows


def upsert_local_db(rows):
    LOCAL_DB_FILE.parent.mkdir(parents=True, exist_ok=True)
    now_str = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    conn = sqlite3.connect(str(LOCAL_DB_FILE), timeout=20.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    with conn:
        conn.execute(CREATE_TABLE_SQL)
        for r in rows:
            conn.execute(
                """
                INSERT OR REPLACE INTO kofia_market_funds
                    (date, deposit_eok, credit_eok, credit_ratio, liquidation_eok, source, updated_at)
                VALUES (?, ?, ?, ?, ?, 'KOFIA', ?)
                """,
                (r["date"], r["deposit_eok"], r["credit_eok"], r["credit_ratio"], r["liquidation_eok"], now_str),
            )
    conn.close()


def push_to_oracle_db(rows) -> bool:
    if not KEY_FILE.exists():
        log(f"[WARN] SSH key not found at {KEY_FILE}. Local DB updated only.")
        return False

    payload = json.dumps(rows, ensure_ascii=False).encode("utf-8")
    remote_py = r"""
import sys, json, sqlite3
from datetime import datetime, timezone, timedelta

rows = json.loads(sys.stdin.read())
db_path = "/home/ubuntu/apps/data/krx_market_cache.db"
now_str = datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")

conn = sqlite3.connect(db_path, timeout=20.0)
conn.execute("PRAGMA journal_mode=WAL;")
conn.execute("PRAGMA busy_timeout=10000;")
with conn:
    conn.execute('''
    CREATE TABLE IF NOT EXISTS kofia_market_funds (
        date TEXT PRIMARY KEY,
        deposit_eok REAL,
        credit_eok REAL,
        credit_ratio REAL,
        liquidation_eok REAL,
        source TEXT DEFAULT 'KOFIA',
        updated_at TEXT
    );
    ''')
    upgraded_from_naver = 0
    for r in rows:
        cur = conn.execute("SELECT source FROM kofia_market_funds WHERE date = ?", (r["date"],))
        ex = cur.fetchone()
        if ex and ex[0] == "NAVER":
            upgraded_from_naver += 1
        conn.execute('''
        INSERT OR REPLACE INTO kofia_market_funds
            (date, deposit_eok, credit_eok, credit_ratio, liquidation_eok, source, updated_at)
        VALUES (?, ?, ?, ?, ?, 'KOFIA', ?)
        ''', (r["date"], r["deposit_eok"], r["credit_eok"], r["credit_ratio"], r["liquidation_eok"], now_str))
    conn.execute('''
    INSERT INTO collection_log (run_time, target_date, job_name, status, row_count, duration_sec, message)
    VALUES (?, ?, 'kofia_official_sync', 'SUCCESS', ?, 0.5, ?)
    ''', (now_str, rows[-1]["date"].replace("-", ""), len(rows), f"[KOFIA Official] Upserted {len(rows)} rows (upgraded {upgraded_from_naver} NAVER rows)"))
conn.close()
print(f"ORACLE_OK: upserted={len(rows)}, upgraded_naver={upgraded_from_naver}, latest={rows[-1]['date']}")
"""

    b64_code = base64.b64encode(remote_py.encode("utf-8")).decode("ascii")
    ssh_cmd = [
        "ssh",
        "-i", str(KEY_FILE),
        "-o", "StrictHostKeyChecking=no",
        "-o", "ConnectTimeout=10",
        f"{USER}@{HOST_IP}",
        f"/home/ubuntu/venv_apps/bin/python3 -c \"import base64; exec(base64.b64decode('{b64_code}').decode())\"",
    ]

    creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    res = subprocess.run(
        ssh_cmd,
        input=payload,
        capture_output=True,
        timeout=30,
        creationflags=creationflags,
    )
    out = res.stdout.decode("utf-8", errors="replace").strip()
    err = res.stderr.decode("utf-8", errors="replace").strip()
    if res.returncode == 0 and "ORACLE_OK" in out:
        log(f"[ORACLE] {out}")
        return True
    else:
        log(f"[ERROR] Oracle push failed (rc={res.returncode}): {err or out}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Sync Official KOFIA 3 metrics from Local PC to Oracle Server 1")
    parser.add_argument("--days", type=int, default=45, help="Lookback calendar days to fetch from KOFIA (default: 45)")
    parser.add_argument("--local-only", action="store_true", help="Update local DB only without pushing to Oracle")
    args = parser.parse_args()

    t0 = time.time()
    log(f"Starting KOFIA Official Sync (lookback={args.days} days)...")

    try:
        rows = fetch_kofia_official(days=args.days)
    except Exception as e:
        log(f"[FAIL] KOFIA fetch error: {e}")
        return 1

    if not rows:
        log("[WARN] No rows returned from KOFIA FreeSIS.")
        return 1

    latest = rows[-1]
    log(
        f"[KOFIA] Fetched {len(rows)} days ({rows[0]['date']} ~ {latest['date']}) | "
        f"Latest: 예탁금={latest['deposit_eok']}억, 신용={latest['credit_eok']}억, 반대매매={latest['liquidation_eok']}억"
    )

    try:
        upsert_local_db(rows)
        log(f"[LOCAL] Updated {LOCAL_DB_FILE} ({len(rows)} rows, source=KOFIA)")
    except Exception as e:
        log(f"[WARN] Local DB update failed: {e}")

    ok_remote = True
    if not args.local_only:
        ok_remote = push_to_oracle_db(rows)

    log(f"Completed in {time.time() - t0:.2f}s (oracle_synced={ok_remote})")
    return 0 if ok_remote else 1


if __name__ == "__main__":
    sys.exit(main())
