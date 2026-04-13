package handler

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/zc/tri-flow-api-demo/config"
	"github.com/zc/tri-flow-api-demo/service"
)

func RegisterSSE(r *gin.Engine) {
	r.GET("/api/sse", handleSSE)
}

func handleSSE(c *gin.Context) {
	d, err := parseDelay(c.Query("delay"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.WriteHeader(http.StatusOK)

	start := time.Now()
	ticker := time.NewTicker(config.SSEProgressTick)
	defer ticker.Stop()
	deadline := time.NewTimer(d)
	defer deadline.Stop()

	ctx := c.Request.Context()
	w := c.Writer

	writeEvent := func(name string, data any) {
		b, _ := json.Marshal(data)
		fmt.Fprintf(w, "event:%s\ndata:%s\n\n", name, b)
		w.Flush()
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			res := &service.Result{
				QueryID:    uuid.NewString(),
				Data:       fmt.Sprintf("result-for-%v", d),
				DurationMS: time.Since(start).Milliseconds(),
			}
			writeEvent("result", res)
			return
		case t := <-ticker.C:
			elapsed := t.Sub(start)
			percent := int(elapsed * 100 / d)
			if percent > 99 {
				percent = 99
			}
			writeEvent("progress", gin.H{
				"elapsed_ms": elapsed.Milliseconds(),
				"percent":    percent,
			})
		}
	}
}
