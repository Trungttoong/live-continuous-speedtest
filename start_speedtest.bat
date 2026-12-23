@echo off
title Live Continuous Speedtest (localhost:8765)
cd /d "%~dp0"
echo Starting Live Continuous Speedtest at http://localhost:8765 ...
start "" http://localhost:8765
python speedtest_ui_server.py
pause
