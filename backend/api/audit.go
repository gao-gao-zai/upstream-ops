package api

import (
	"net/http"
	"strconv"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// registerAudit 安全审计日志查询。只读接口；日志写入在 identity 包各操作点内联。
func registerAudit(g *gin.RouterGroup, d *Deps) {
	g.GET("/audit-logs", func(c *gin.Context) { listAuditLogs(c, d) })
}

func listAuditLogs(c *gin.Context, d *Deps) {
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	filter := storage.AuditFilter{
		Action:   c.Query("action"),
		Actor:    c.Query("actor"),
		Result:   c.Query("result"),
		Page:     parsePositiveQueryInt(c.Query("page"), 1),
		PageSize: parsePositiveQueryInt(c.Query("page_size"), 50),
	}
	if start := c.Query("start"); start != "" {
		if ts, err := strconv.ParseInt(start, 10, 64); err == nil {
			t := time.Unix(ts, 0)
			filter.Start = &t
		}
	}
	if end := c.Query("end"); end != "" {
		if ts, err := strconv.ParseInt(end, 10, 64); err == nil {
			t := time.Unix(ts, 0)
			filter.End = &t
		}
	}
	logs, total, err := svc.ListAuditLogs(filter)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"items":     logs,
			"total":     total,
			"page":      filter.Page,
			"page_size": filter.PageSize,
		},
	})
}

func parsePositiveQueryInt(value string, fallback int) int {
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}
