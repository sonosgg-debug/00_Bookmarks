@echo off
setlocal
cd /d "%~dp0"

echo =========================================================
echo   KRX Market Cache DB Sync (Oracle Server -^> Local PC)
echo =========================================================
echo.

if exist "scripts\sync_krx_db.py" (
    python "scripts\sync_krx_db.py"
) else (
    python "00 Bookmarks\scripts\sync_krx_db.py"
)

echo.
pause
endlocal
