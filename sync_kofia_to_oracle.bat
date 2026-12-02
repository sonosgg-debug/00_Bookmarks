@echo off
setlocal
cd /d "%~dp0"

echo =========================================================
echo   KOFIA Official 3-Metrics Sync (Local PC -^> Oracle DB)
echo =========================================================
echo.

if exist "scripts\sync_kofia_to_oracle.py" (
    python "scripts\sync_kofia_to_oracle.py" %*
) else (
    python "00 Bookmarks\scripts\sync_kofia_to_oracle.py" %*
)

echo.
pause
endlocal
