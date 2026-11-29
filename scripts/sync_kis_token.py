"""
KIS Token Synchronizer for Local PC (오라클 서버 -> 로컬 PC 토큰 동기화 도구)
- 오라클 서버에서 매일 03:00에 발급/갱신된 공용 kis_token.json을 로컬 PC(00 API Key)로 가져옵니다.
- 만약 원격 토큰이 만료되었거나 임박한 경우, SSH를 통해 오라클 서버에서 즉시 새 토큰을 발급받아 동기화합니다.
- KIS API 서버로의 중복 발급 요청을 원천적으로 0건으로 유지합니다.
"""

import os
import sys
import json
import time
import subprocess
from datetime import datetime
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
KEY_FILE = ROOT_DIR / "00 API Key" / "ssh-key-2026-10-24.key"
LOCAL_TOKEN_FILE = ROOT_DIR / "00 API Key" / "kis_token.json"
HOST_IP = "168.110.38.90"
USER = "ubuntu"
REMOTE_TOKEN_FILE = "/home/ubuntu/apps/kis_token.json"

def sync_from_oracle():
    print("=" * 65)
    print("  KIS OpenAPI Token Synchronization (Oracle Server -> Local PC)")
    print("=" * 65)
    
    if not KEY_FILE.exists():
        print(f"[ERROR] SSH key not found at {KEY_FILE}")
        return False

    now_ts = time.time()
    now_str = datetime.fromtimestamp(now_ts).strftime("%Y-%m-%d %H:%M:%S")

    LOCAL_TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp_local = LOCAL_TOKEN_FILE.with_suffix(".tmp")

    def download_remote_token():
        scp_cmd = [
            "scp", "-i", str(KEY_FILE),
            "-o", "StrictHostKeyChecking=no",
            "-o", "ConnectTimeout=8",
            f"{USER}@{HOST_IP}:{REMOTE_TOKEN_FILE}",
            str(tmp_local)
        ]
        res = subprocess.run(scp_cmd, capture_output=True, text=True)
        if res.returncode == 0 and tmp_local.exists():
            try:
                with open(tmp_local, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                return None
        return None

    # 1. Download token from Oracle server
    print(f"[{now_str}] Downloading token from {USER}@{HOST_IP}:{REMOTE_TOKEN_FILE}...")
    token_data = download_remote_token()

    # 2. Check if downloaded token is valid (must have at least 5 minutes remaining)
    is_remote_valid = False
    if token_data and "access_token" in token_data:
        exp_ts = token_data.get("expires_at", 0)
        if exp_ts > (now_ts + 300):
            is_remote_valid = True

    # 3. If remote token is expired or expiring, trigger renewal on Server 1 via SSH
    if not is_remote_valid:
        exp_info = token_data.get("expires_at_kst", "Unknown") if token_data else "None"
        print(f"[WARN] Remote token on Oracle server is expired or missing (Expires: {exp_info}).")
        print("[TRIGGER] Requesting fresh token generation on Oracle server via SSH...")
        ssh_cmd = [
            "ssh", "-i", str(KEY_FILE),
            "-o", "StrictHostKeyChecking=no",
            "-o", "ConnectTimeout=10",
            f"{USER}@{HOST_IP}",
            "/home/ubuntu/venv_apps/bin/python3 /home/ubuntu/apps/scripts/kis_token_manager.py"
        ]
        res_ssh = subprocess.run(ssh_cmd, capture_output=True, text=True)
        if res_ssh.stdout:
            for l in res_ssh.stdout.strip().splitlines():
                print(f"     {l}")

        # Re-download the newly generated token
        token_data = download_remote_token()
        if token_data and "access_token" in token_data and token_data.get("expires_at", 0) > now_ts:
            is_remote_valid = True

    # 4. Save and report if valid
    if is_remote_valid and token_data:
        os.replace(tmp_local, LOCAL_TOKEN_FILE)
        exp_kst = token_data.get("expires_at_kst", "N/A")
        iss_kst = token_data.get("issued_at_kst", "N/A")
        rem_hours = (token_data["expires_at"] - now_ts) / 3600.0
        
        print(f"[OK] Token synced successfully to: {LOCAL_TOKEN_FILE}")
        print(f"     - Issued at:  {iss_kst}")
        print(f"     - Expires at: {exp_kst} (Remaining: {rem_hours:.1f} hours)")
        print(f"     - Token head: {token_data['access_token'][:18]}...")
        return True

    # 5. Fallback: If Oracle server is unreachable, check local or issue locally
    if tmp_local.exists():
        tmp_local.unlink()

    print("[WARN] Could not obtain a valid token from Oracle server.")
    if LOCAL_TOKEN_FILE.exists():
        try:
            with open(LOCAL_TOKEN_FILE, "r", encoding="utf-8") as f:
                cached = json.load(f)
            if cached.get("expires_at", 0) > (now_ts + 300):
                rem_h = (cached["expires_at"] - now_ts) / 3600.0
                print(f"[INFO] Using existing local token (still valid for {rem_h:.1f} hours).")
                return True
        except Exception:
            pass

    print("[FALLBACK] Attempting local token issuance via Central Token Manager...")
    manager_script = ROOT_DIR / "00 Bookmarks" / "scripts" / "kis_token_manager.py"
    res_mgr = subprocess.run([sys.executable, str(manager_script)])
    return res_mgr.returncode == 0


if __name__ == "__main__":
    success = sync_from_oracle()
    sys.exit(0 if success else 1)
