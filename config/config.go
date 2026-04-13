package config

import "time"

const (
	MaxDelay           = 60 * time.Second
	MaxJobDuration     = 5 * time.Minute
	CallbackTimeout    = 5 * time.Second
	ServerReadTimeout  = 10 * time.Second
	ServerWriteTimeout time.Duration = 0 // 0 = 不限，由 handler 用 context 自行管理（避免砍到 SSE）
	ServerIdleTimeout  = 120 * time.Second
	SSEProgressTick    = 1 * time.Second
	DefaultAddr        = ":8080"
)
