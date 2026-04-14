# Tri-Flow API Demo — Design

Date: 2026-04-13

## 目的

在同一個 Go server 展示四種 API 回應模式，供學習與對比：

1. **Sync**：阻塞等待，直接回傳結果
2. **Async (Polling)**：建立 job，client 自行輪詢狀態
3. **Async (Callback)**：client 提供 callback URL，server 完成後主動回傳
4. **SSE**：Server-Sent Events 串流進度與結果

並內建一個 callback 接收端點，讓 callback 模式可以在同一個 server 內閉環驗證。

## 技術選型

- **語言**：Go 1.26.2（本機版本）
- **框架**：Gin
- **儲存**：in-memory（`sync.Map` + slice with mutex），demo 用途不接外部儲存
- **模擬查詢**：以 `delay` 參數控制 sleep 時間，回傳固定結構的假結果

## API 規格

所有 API 共用「模擬查詢」邏輯：依 `delay` 時長 sleep，然後產出結果：
```json
{ "query_id": "<uuid>", "data": "result-for-<delay>", "duration_ms": <int> }
```

### 1. Sync

- `GET /api/sync?delay=2s`
- 阻塞 `delay` 時間後回傳 `200` + 查詢結果 JSON
- client 斷線 → 透過 request context 立即中止 sleep

### 2. Async — Polling

- `POST /api/async/jobs`
  - Body: `{ "delay": "3s" }`
  - Response `202`: `{ "job_id": "<uuid>" }`
  - 背景 goroutine 執行查詢，完成後寫回 store
- `GET /api/async/jobs/:id`
  - `pending`：`{ "status": "pending" }`
  - `done`：`{ "status": "done", "result": { ... } }`
  - `failed`：`{ "status": "failed", "error": "..." }`（超過 MaxJobDuration 或 server 關機時）
  - 不存在：`404`

### 3. Async — Callback

- `POST /api/async/callback`
  - Body: `{ "delay": "3s", "callback_url": "http://..." }`
  - Response `202`: `{ "job_id": "<uuid>" }`
  - 背景 goroutine 完成後 `POST` 結果 JSON 到 `callback_url`
  - callback 失敗不重試（demo 簡化），log 錯誤

### 4. SSE

- `GET /api/sse?delay=5s`
- Content-Type: `text/event-stream`
- 每 1 秒推一個 `progress` event：`{ "elapsed_ms": <int>, "percent": <int> }`
- 最後推一個 `result` event，內容為查詢結果 JSON，然後關閉連線
- client 斷線 → request context 取消，goroutine 立即結束

### 5. Callback Sink（內建接收端）

- `POST /api/callback-sink`
  - 接收任意 JSON body，記錄 `{ received_at, headers, body }` 到 in-memory log
  - Response `200`: `{ "ok": true }`
- `GET /api/callback-sink/logs`
  - Response: `[ { received_at, headers, body }, ... ]`（最新在前）

## Timeout 與逾時處理

四種模式的 timeout 特性不同，這是本 demo 的核心學習點之一。

### 全域常數

```go
const (
    MaxDelay         = 60 * time.Second   // 所有 API 的 delay 參數上限
    MaxJobDuration   = 5 * time.Minute    // 背景 job 的硬上限
    CallbackTimeout  = 5 * time.Second    // 外呼 callback URL 的 HTTP timeout
    ServerReadTimeout  = 10 * time.Second
    ServerWriteTimeout = 0                // 不設，改由各 handler 管理；否則 SSE 會被砍
    ServerIdleTimeout  = 120 * time.Second
)
```

> **為何 WriteTimeout 設 0？** Gin/`net/http` 的 `WriteTimeout` 是連線層級，會無差別砍掉超時連線，對 SSE 長連線致命。改為各 handler 自行用 `context` 控制超時，更精準。

### 各 API 的處理策略

| API | Request context 綁定 | 超時來源 | 超時行為 |
|---|---|---|---|
| Sync | ✅ 綁 request context | `delay > MaxDelay` → 400；client 斷線 → ctx.Done() 中止 | 立即停止 sleep，handler return |
| Async Polling | ❌ 用根 context | `MaxJobDuration` | job 狀態設為 `failed` |
| Async Callback | ❌ 用根 context | `MaxJobDuration`；外呼 `CallbackTimeout` | job `failed` 或 callback log 錯誤 |
| SSE | ✅ 綁 request context | `delay > MaxDelay` → 400；client 斷線 → stream 結束 | goroutine 立即退出 |

### 關鍵設計點

- **Sync handler 用 `select`**：
  ```go
  select {
  case <-time.After(delay):
      // 回傳結果
  case <-c.Request.Context().Done():
      return // client 斷線
  }
  ```

- **Async 背景 job 用根 context**：來自 `main.go` 的 `signal.NotifyContext`，而非 request context，否則 HTTP 202 回完後 request context 會立即取消，job 跟著死。根 context 只在 server 關機時取消。

- **MaxJobDuration 保險**：避免參數穿透漏洞或程式 bug 導致 job 永不結束。超過即標記 `failed`。

- **Callback 外呼限時**：`http.Client{Timeout: CallbackTimeout}`，避免 callback URL hang 住 goroutine。

- **Graceful shutdown**：收到 SIGINT/SIGTERM → 根 context 取消 → 背景 job 看到 `ctx.Done()` 自行結束（標記 `failed`）→ `http.Server.Shutdown()` 等待 in-flight request 結束。

## 專案結構

```
tri-flow-api-demo/
├── main.go                    # Gin 啟動、路由註冊、graceful shutdown
├── config/
│   └── config.go              # 全域常數（MaxDelay 等）
├── handler/
│   ├── sync.go
│   ├── async_poll.go
│   ├── async_callback.go
│   ├── sse.go
│   └── callback_sink.go
├── service/
│   └── query.go               # 模擬查詢核心（sleep + 假結果產生）
├── store/
│   ├── jobs.go                # job 狀態儲存（sync.Map）
│   └── callbacks.go           # callback log 儲存（slice + mutex）
├── go.mod
├── go.sum
└── README.md                  # 四種模式的 curl 範例 + 閉環 demo 流程
```

## 其他設計決策

- **Job store**：`sync.Map[string]*Job`。`Job` 含 `ID, Status, Result, Error, CreatedAt, FinishedAt`。
- **Callback store**：`[]CallbackRecord` 受 `sync.Mutex` 保護；讀取時複製切片回傳。
- **UUID**：使用 `github.com/google/uuid`。
- **Delay parsing**：`time.ParseDuration`；超過 `MaxDelay` 回 400。
- **SSE 實作**：Gin `c.Stream()` + `time.Ticker`；每 tick 推 progress，結束推 result 後 return false 關閉串流。

## 錯誤處理

- 參數錯誤（`delay` 無法解析、超過 `MaxDelay`）→ `400 { error: "..." }`
- Job 不存在 → `404`
- Job 超時 → 狀態轉 `failed`（polling 會看到）
- Callback URL 打不通 → log error，不影響 job
- SSE client 斷線 → `c.Stream` 偵測後結束 goroutine

## 測試手法（README 範例）

```bash
# Sync
curl "http://localhost:8080/api/sync?delay=2s"

# Async Polling
JOB=$(curl -s -XPOST localhost:8080/api/async/jobs -d '{"delay":"3s"}' | jq -r .job_id)
curl localhost:8080/api/async/jobs/$JOB    # pending
sleep 4
curl localhost:8080/api/async/jobs/$JOB    # done + result

# Async Callback（閉環驗證）
curl -XPOST localhost:8080/api/async/callback \
  -d '{"delay":"2s","callback_url":"http://localhost:8080/api/callback-sink"}'
sleep 3
curl localhost:8080/api/callback-sink/logs

# SSE
curl -N "http://localhost:8080/api/sse?delay=5s"

# 觀察 timeout：client 端中斷 sync（server 應立即停止 sleep）
timeout 1 curl "http://localhost:8080/api/sync?delay=10s"
```

## 非目標（Out of Scope）

- 認證、rate limit、檔案上傳（未來擴充）
- 持久化儲存（重啟即清空）
- Callback 重試與冪等性
- Prometheus / tracing
- Docker / Swagger

## 未來擴充路線

因選用 Gin，後續可透過社群 middleware 快速加入：
- Auth：`gin-contrib/authz` 或 JWT middleware
- Rate limit：`ulule/limiter`
- 檔案上傳：`c.FormFile` 原生支援
