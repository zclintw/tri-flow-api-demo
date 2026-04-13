package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/config"
	"github.com/zc/tri-flow-api-demo/service"
	"github.com/zc/tri-flow-api-demo/store"
)

type createJobRequest struct {
	Delay string `json:"delay"`
}

// rootCtx: server 根 context（來自 main.go signal.NotifyContext）
func RegisterAsyncPoll(r *gin.Engine, js *store.JobStore, rootCtx context.Context) {
	r.POST("/api/async/jobs", func(c *gin.Context) {
		var req createJobRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		d, err := parseDelay(req.Delay)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		job := js.Create()
		go runJob(rootCtx, js, job.ID, d)
		c.JSON(http.StatusAccepted, gin.H{"job_id": job.ID})
	})

	r.GET("/api/async/jobs/:id", func(c *gin.Context) {
		job, ok := js.Get(c.Param("id"))
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
			return
		}
		c.JSON(http.StatusOK, job.Snapshot())
	})
}

func runJob(rootCtx context.Context, js *store.JobStore, jobID string, d time.Duration) {
	ctx, cancel := context.WithTimeout(rootCtx, config.MaxJobDuration)
	defer cancel()
	res, err := service.RunQuery(ctx, d)
	if err != nil {
		js.MarkFailed(jobID, err.Error())
		return
	}
	js.MarkDone(jobID, res)
}
