@echo off
setlocal
cd /d "%~dp0"
wsl.exe -d VinDay28 -- bash tools/windows-lab.sh up
if errorlevel 1 goto failed
start "" http://127.0.0.1:28101/
exit /b 0
:failed
echo Khong the khoi dong. Xem README.md va kiem tra Docker, WSL VinDay28, .llm.env.
pause
exit /b 1
