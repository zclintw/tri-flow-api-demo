package handler

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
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

	ctx := c.Request.Context()

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")

	// Run query in goroutine; results returned via channel
	type queryResult struct {
		res *service.Result
		err error
	}
	resultCh := make(chan queryResult, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		res, err := service.RunQuery(ctx, d)
		resultCh <- queryResult{res, err}
	}()
	defer wg.Wait()

	start := time.Now()
	ticker := time.NewTicker(config.SSEProgressTick)
	defer ticker.Stop()

	w := c.Writer
	flusher, canFlush := w.(http.Flusher)

	writeEvent := func(name string, data any) {
		b, err := json.Marshal(data)
		if err != nil {
			return
		}
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, b)
		if canFlush {
			flusher.Flush()
		}
	}

	for {
		select {
		case qr := <-resultCh:
			if qr.err == nil {
				writeEvent("result", qr.res)
			}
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
		case <-ctx.Done():
			return
		}
	}
}
