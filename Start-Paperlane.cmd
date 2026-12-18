@echo off
setlocal
cd /d "%~dp0"
docker desktop start
docker compose --profile shop --profile ui up -d
if errorlevel 1 goto error
powershell.exe -NoProfile -Command "for ($i=0;$i -lt 90;$i++) {try { $null=Invoke-RestMethod http://127.0.0.1:8090/api/catalog -TimeoutSec 4; exit 0 } catch { Start-Sleep -Seconds 2 }}; exit 1"
if errorlevel 1 goto error
echo Keep this window open. Copy the URL in output\Trainer-link.txt once ready.
node scripts/demo-gateway.mjs paperlane-orders-jpr
if errorlevel 1 goto error
exit /b 0
:error
echo Unable to start. Check Docker, Node.js, cloudflared, and whether another demo is already running.
pause
exit /b 1
