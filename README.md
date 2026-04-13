# tri-flow-api-demo

展示同一個 Go server 提供四種 API 回應模式：
- **Sync**（同步阻塞）：等待查詢完成後直接回傳結果
- **Async Polling**（非同步輪詢）：立即回傳 job_id，client 自行輪詢狀態
- **Async Callback**（非同步回呼）：立即回傳 job_id，完成後 POST 結果到指定 URL
- **SSE**（Server-Sent Events）：串流推送進度與最終結果

附帶內建 callback sink，可在同一個 server 內閉環驗證 callback 模式。

## 需求

- Go 1.26.2

## 啟動

```bash
go run .
# listening on :8080
```

## API

### 1. Sync — `GET /api/sync?delay=2s`

```bash
curl "http://localhost:8080/api/sync?delay=2s"
```

回傳（阻塞 2 秒後）：
```json
{"query_id":"...","data":"result-for-2s","duration_ms":2001}
```

### 2. Async Polling

```bash
# 建立 job
JOB=$(curl -s -XPOST localhost:8080/api/async/jobs \
  -H 'Content-Type: application/json' \
  -d '{"delay":"3s"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')

# 立即查 → pending
curl localhost:8080/api/async/jobs/$JOB

# 等待後查 → done + result
sleep 4
curl localhost:8080/api/async/jobs/$JOB
```

### 3. Async Callback（閉環驗證）

```bash
# 發送，callback_url 指向內建 sink
curl -s -XPOST localhost:8080/api/async/callback \
  -H 'Content-Type: application/json' \
  -d '{"delay":"2s","callback_url":"http://localhost:8080/api/callback-sink"}'

# 等待後查看 sink 收到的 callback
sleep 3
curl localhost:8080/api/callback-sink/logs | python3 -m json.tool
```

### 4. SSE

```bash
curl -N "http://localhost:8080/api/sse?delay=5s"
```

每秒收到 progress event，5 秒後收到 result event：
```
event: progress
data: {"elapsed_ms":1002,"percent":20}

event: progress
data: {"elapsed_ms":2003,"percent":40}

...

event: result
data: {"query_id":"...","data":"result-for-5s","duration_ms":5001}
```

## Timeout 說明

| API | Delay 上限 | Client 斷線 | 背景 timeout |
|---|---|---|---|
| Sync | 60s | 立即中止 | — |
| Async Polling | 60s | 不影響 job | MaxJobDuration 5min |
| Async Callback | 60s | 不影響 job | MaxJobDuration 5min，callback POST 5s |
| SSE | 60s | 立即中止 | — |

## 測試

```bash
go test ./... -race
```

## 專案結構

```
tri-flow-api-demo/
├── main.go                    # server 啟動、路由、graceful shutdown
├── config/config.go           # 全域常數
├── service/query.go           # 模擬查詢核心（sleep + 假結果）
├── store/
│   ├── jobs.go                # job 狀態（sync.Map）
│   └── callbacks.go           # callback log（slice + mutex）
└── handler/
    ├── common.go              # parseDelay
    ├── sync.go                # GET /api/sync
    ├── async_poll.go          # POST /api/async/jobs, GET /api/async/jobs/:id
    ├── async_callback.go      # POST /api/async/callback
    ├── sse.go                 # GET /api/sse
    └── callback_sink.go       # POST/GET /api/callback-sink
```
