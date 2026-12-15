@echo off
setlocal
cd /d "%~dp0"
wsl.exe -d VinDay28 -- bash tools/windows-lab.sh stop
if errorlevel 1 pause
