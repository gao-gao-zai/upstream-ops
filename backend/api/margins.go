package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

var marginAPILocation = loadMarginAPILocation()

func loadMarginAPILocation() *time.Location {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return time.FixedZone("Asia/Shanghai", 8*60*60)
	}
	return loc
}

func registerMargins(g *gin.RouterGroup, d *Deps) {
	if d.MarginSvc == nil {
		return
	}
	g.GET("/downstream/margins/summary", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		start, end, ok := marginRange(c)
		if !ok {
			return
		}
		result, err := d.MarginSvc.Summary(c.Request.Context(), start, end)
		marginResponse(c, result, err)
	})
	g.GET("/downstream/margins/trend", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		start, end, ok := marginRange(c)
		if !ok {
			return
		}
		interval := strings.TrimSpace(c.DefaultQuery("interval", "day"))
		if interval != "hour" && interval != "day" && interval != "week" {
			fail(c, http.StatusBadRequest, errors.New("interval 必须是 hour、day 或 week"))
			return
		}
		result, err := d.MarginSvc.Trend(start, end, interval)
		marginResponse(c, result, err)
	})
	g.GET("/downstream/margins/breakdown", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		start, end, ok := marginRange(c)
		if !ok {
			return
		}
		scope := strings.TrimSpace(c.DefaultQuery("scope", "group"))
		if scope != "group" && scope != "channel" {
			fail(c, http.StatusBadRequest, errors.New("scope 必须是 group 或 channel"))
			return
		}
		page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
		pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))
		result, err := d.MarginSvc.Breakdown(scope, start, end, page, pageSize, c.DefaultQuery("sort", "margin_asc"))
		marginResponse(c, result, err)
	})
	g.GET("/downstream/margins/detail", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		start, end, ok := marginRange(c)
		if !ok {
			return
		}
		scope, id := strings.TrimSpace(c.Query("scope")), strings.TrimSpace(c.Query("id"))
		if (scope != "group" && scope != "channel") || id == "" {
			fail(c, http.StatusBadRequest, errors.New("scope 和 id 无效"))
			return
		}
		result, err := d.MarginSvc.Detail(scope, id, start, end)
		marginResponse(c, result, err)
	})
	g.POST("/downstream/margins/refresh", func(c *gin.Context) {
		if err := d.MarginSvc.Refresh(c.Request.Context()); err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"refreshed": true}})
	})
	g.POST("/downstream/margins/reconcile", func(c *gin.Context) {
		start, end, ok := marginRange(c)
		if !ok {
			return
		}
		if end.Sub(start) > 3*24*time.Hour {
			fail(c, http.StatusBadRequest, errors.New("手动清算范围不能超过 3 天"))
			return
		}
		if err := d.MarginSvc.Settle(c.Request.Context(), start, end, false); err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"reconciled": true, "start": start, "end": end}})
	})
	g.GET("/downstream/margins/jobs", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		result, err := d.MarginSvc.Jobs()
		marginResponse(c, result, err)
	})
}

func marginRange(c *gin.Context) (time.Time, time.Time, bool) {
	now := time.Now().In(marginAPILocation)
	start := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, marginAPILocation)
	end := now
	var err error
	if raw := strings.TrimSpace(c.Query("start")); raw != "" {
		start, err = parseMarginTime(raw)
		if err != nil {
			fail(c, http.StatusBadRequest, errors.New("start 必须是 Unix 秒时间戳或 RFC3339 时间"))
			return time.Time{}, time.Time{}, false
		}
	}
	if raw := strings.TrimSpace(c.Query("end")); raw != "" {
		end, err = parseMarginTime(raw)
		if err != nil {
			fail(c, http.StatusBadRequest, errors.New("end 必须是 Unix 秒时间戳或 RFC3339 时间"))
			return time.Time{}, time.Time{}, false
		}
	}
	if !end.After(start) || end.Sub(start) > 366*24*time.Hour {
		fail(c, http.StatusBadRequest, errors.New("时间范围无效或超过 366 天"))
		return time.Time{}, time.Time{}, false
	}
	return start, end, true
}

func parseMarginTime(raw string) (time.Time, error) {
	if unix, err := strconv.ParseInt(raw, 10, 64); err == nil {
		// 前端统一传 Unix 秒。兼容误传毫秒的调用，避免 13 位时间戳越界到远未来。
		if unix > 1_000_000_000_000 || unix < -1_000_000_000_000 {
			unix /= 1000
		}
		return time.Unix(unix, 0).In(marginAPILocation), nil
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, err
	}
	return parsed.In(marginAPILocation), nil
}

func marginResponse(c *gin.Context, data any, err error) {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		fail(c, http.StatusNotFound, errors.New("尚未配置下游实例"))
		return
	}
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": data})
}
