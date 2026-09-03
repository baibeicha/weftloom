#!/bin/bash
set -e

echo "================================================================="
echo "   STARTING WEFTLOOM DISTRIBUTED CLUSTER DEMO"
echo "================================================================="

echo "[1/4] Starting Weftloom Controller on :9090..."
weft controller --listen :9090 &
CTRL_PID=$!
sleep 2

echo "[2/4] Starting Worker 1 (WorkerID: worker-node-1, MaxRPS: 500)..."
weft worker --controller localhost:9090 --worker-id worker-node-1 --max-rps 500 --labels dc=eu-west,zone=a &
W1_PID=$!
sleep 1

echo "[3/4] Starting Worker 2 (WorkerID: worker-node-2, MaxRPS: 500)..."
weft worker --controller localhost:9090 --worker-id worker-node-2 --max-rps 500 --labels dc=eu-west,zone=b &
W2_PID=$!
sleep 2

trap "kill $CTRL_PID $W1_PID $W2_PID 2>/dev/null || true" EXIT

echo "[4/4] Checking Cluster Membership..."
weft cluster status --controller localhost:9090

echo
echo "Submitting Distributed Load Test Job (400 RPS split across both workers)..."
weft job submit --config cluster_job.yaml --bundle order.proto --controller localhost:9090 --watch

echo
echo "Cluster demo completed successfully."
