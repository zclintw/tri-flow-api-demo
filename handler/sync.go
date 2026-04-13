package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/service"
)

func RegisterSync(r *gin.Engine) {
	r.GET("/api/sync", handleSync)
}

func handleSync(c *gin.Context) {
	d, err := parseDelay(c.Query("delay"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := service.RunQuery(c.Request.Context(), d)
	if err != nil {
		c.JSON(http.StatusRequestTimeout, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, res)
}
