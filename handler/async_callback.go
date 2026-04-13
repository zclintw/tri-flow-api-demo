package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/config"
	"github.com/zc/tri-flow-api-demo/service"
	"github.com/zc/tri-flow-api-demo/store"
)

type callbackJobRequest struct {
	Delay       string `json:"delay"`
	CallbackURL string `json:"callback_url"`
}

func RegisterAsyncCallback(r *gin.Engine, js *store.JobStore, rootCtx context.Context) {
	r.POST("/api/async/callback", func(c *gin.Context) {
		var req callbackJobRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		d, err := parseDelay(req.Delay)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		u, err := url.ParseRequestURI(req.CallbackURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid callback_url"})
			return
		}
		job := js.Create()
		go runCallbackJob(rootCtx, js, job.ID, d, req.CallbackURL)
		c.JSON(http.StatusAccepted, gin.H{"job_id": job.ID})
	})
}

func runCallbackJob(rootCtx context.Context, js *store.JobStore, jobID string, d time.Duration, callbackURL string) {
	ctx, cancel := context.WithTimeout(rootCtx, config.MaxJobDuration)
	defer cancel()
	res, err := service.RunQuery(ctx, d)
	if err != nil {
		js.MarkFailed(jobID, err.Error())
		return
	}
	js.MarkDone(jobID, res)

	callbackPayload := map[string]any{
		"job_id": jobID,
		"result": res,
	}
	body, err := json.Marshal(callbackPayload)
	if err != nil {
		log.Printf("callback marshal failed: %v", err)
		return
	}
	callbackCtx, callbackCancel := context.WithTimeout(rootCtx, config.CallbackTimeout)
	defer callbackCancel()
	client := &http.Client{}
	postReq, err := http.NewRequestWithContext(callbackCtx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		log.Printf("callback build req failed: %v", err)
		return
	}
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(postReq)
	if err != nil {
		log.Printf("callback POST failed: %v", err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		log.Printf("callback returned %d", resp.StatusCode)
	}
}
