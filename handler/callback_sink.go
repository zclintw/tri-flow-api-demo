package handler

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/store"
)

func RegisterCallbackSink(r *gin.Engine, cs *store.CallbackStore) {
	r.POST("/api/callback-sink", func(c *gin.Context) {
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		body := map[string]any{}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				body = map[string]any{"_raw": string(raw)}
			}
		}
		cs.Append(store.CallbackRecord{
			ReceivedAt: time.Now(),
			Headers:    c.Request.Header.Clone(),
			Body:       body,
		})
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.GET("/api/callback-sink/logs", func(c *gin.Context) {
		c.JSON(http.StatusOK, cs.List())
	})
}
