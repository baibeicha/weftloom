@echo off
echo =================================================================
echo   STARTING WEFTLOOM DISTRIBUTED CLUSTER DEMO
echo =================================================================

echo [1/4] Starting Weftloom Controller on :9090...
start "Weftloom Controller" cmd /c "..\..\bin\weft.exe controller --listen :9090"
timeout /t 2 /nobreak > nul

echo [2/4] Starting Worker 1 (WorkerID: worker-node-1, MaxRPS: 500)...
start "Worker 1" cmd /c "..\..\bin\weft.exe worker --controller localhost:9090 --worker-id worker-node-1 --max-rps 500 --labels dc=eu-west,zone=a"
timeout /t 1 /nobreak > nul

echo [3/4] Starting Worker 2 (WorkerID: worker-node-2, MaxRPS: 500)...
start "Worker 2" cmd /c "..\..\bin\weft.exe worker --controller localhost:9090 --worker-id worker-node-2 --max-rps 500 --labels dc=eu-west,zone=b"
timeout /t 2 /nobreak > nul

echo [4/4] Checking Cluster Membership...
..\..\bin\weft.exe cluster status --controller localhost:9090

echo.
echo Submitting Distributed Load Test Job (400 RPS split across both workers)...
..\..\bin\weft.exe job submit --config cluster_job.yaml --bundle order.proto --controller localhost:9090 --watch

echo.
echo Demo finished. You may close the Controller and Worker windows.
pause
