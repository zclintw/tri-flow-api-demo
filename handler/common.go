package handler

import (
	"fmt"
	"time"

	"github.com/zc/tri-flow-api-demo/config"
)

func parseDelay(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, fmt.Errorf("delay is required")
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid delay: %w", err)
	}
	if d < 0 {
		return 0, fmt.Errorf("delay must be >= 0")
	}
	if d > config.MaxDelay {
		return 0, fmt.Errorf("delay exceeds max %s", config.MaxDelay)
	}
	return d, nil
}
