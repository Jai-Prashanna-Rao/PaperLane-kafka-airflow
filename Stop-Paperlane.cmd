@echo off
cd /d "%~dp0"
if not exist output mkdir output
echo stop>output\Stop-session.flag
echo Closing the remote demo. Local Docker services stay running.
