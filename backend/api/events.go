package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func registerEvents(g *gin.RouterGroup, d *Deps) {
	if d.Events == nil {
		return
	}
	g.GET("/events", func(c *gin.Context) { listEvents(c, d) })
	g.GET("/events/stream", func(c *gin.Context) { streamEvents(c, d) })
	g.GET("/events/:id", func(c *gin.Context) { getEvent(c, d) })
}

func listEvents(c *gin.Context, d *Deps) {
	filter, err := eventFilterFromQuery(c)
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	events, total, err := d.Events.List(filter)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	pages := 1
	if total > 0 {
		pages = int((total + int64(filter.PageSize) - 1) / int64(filter.PageSize))
	}
	c.JSON(http.StatusOK, gin.H{"data": gin.H{
		"items":     events,
		"total":     total,
		"page":      filter.Page,
		"page_size": filter.PageSize,
		"pages":     pages,
	}})
}

func getEvent(c *gin.Context, d *Deps) {
	event, err := d.Events.Find(c.Param("id"))
	if errors.Is(err, gorm.ErrRecordNotFound) {
		fail(c, http.StatusNotFound, errors.New("事件不存在"))
		return
	}
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": event})
}

func streamEvents(c *gin.Context, d *Deps) {
	filter, err := eventFilterFromQuery(c)
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	ch, cancel := d.Events.Stream(128)
	defer cancel()

	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		fail(c, http.StatusInternalServerError, errors.New("当前响应不支持流式输出"))
		return
	}
	_, _ = fmt.Fprint(c.Writer, ": connected\n\n")
	flusher.Flush()

	heartbeat := time.NewTicker(20 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-c.Request.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(c.Writer, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case event := <-ch:
			if !eventMatchesFilter(event, filter) {
				continue
			}
			data, err := json.Marshal(event)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(c.Writer, "id: %s\nevent: domain-event\ndata: %s\n\n", event.ID, data); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func eventFilterFromQuery(c *gin.Context) (storage.EventFilter, error) {
	page, err := strconv.Atoi(c.DefaultQuery("page", "1"))
	if err != nil || page < 1 {
		return storage.EventFilter{}, errors.New("page 无效")
	}
	pageSize, err := strconv.Atoi(c.DefaultQuery("page_size", "50"))
	if err != nil || pageSize < 1 || pageSize > 200 {
		return storage.EventFilter{}, errors.New("page_size 必须在 1 到 200 之间")
	}
	filter := storage.EventFilter{
		Type:          c.Query("type"),
		Source:        c.Query("source"),
		AggregateType: c.Query("aggregate_type"),
		AggregateID:   c.Query("aggregate_id"),
		Severity:      c.Query("severity"),
		Visibility:    c.Query("visibility"),
		TraceID:       c.Query("trace_id"),
		CorrelationID: c.Query("correlation_id"),
		Search:        c.Query("search"),
		Page:          page,
		PageSize:      pageSize,
	}
	if raw := strings.TrimSpace(c.Query("start")); raw != "" {
		value, parseErr := time.Parse(time.RFC3339, raw)
		if parseErr != nil {
			return storage.EventFilter{}, errors.New("start 必须是 RFC3339 时间")
		}
		filter.Start = &value
	}
	if raw := strings.TrimSpace(c.Query("end")); raw != "" {
		value, parseErr := time.Parse(time.RFC3339, raw)
		if parseErr != nil {
			return storage.EventFilter{}, errors.New("end 必须是 RFC3339 时间")
		}
		filter.End = &value
	}
	return filter, nil
}

func eventMatchesFilter(event eventbus.Event, filter storage.EventFilter) bool {
	if filter.Type != "" && event.Type != filter.Type {
		return false
	}
	if filter.Source != "" && event.Source != filter.Source {
		return false
	}
	if filter.AggregateType != "" && event.AggregateType != filter.AggregateType {
		return false
	}
	if filter.AggregateID != "" && event.AggregateID != filter.AggregateID {
		return false
	}
	if filter.Severity != "" && string(event.Severity) != filter.Severity {
		return false
	}
	if filter.Visibility != "" && string(event.Visibility) != filter.Visibility {
		return false
	}
	if filter.TraceID != "" && event.TraceID != filter.TraceID {
		return false
	}
	if filter.CorrelationID != "" && event.CorrelationID != filter.CorrelationID {
		return false
	}
	if filter.Start != nil && event.OccurredAt.Before(*filter.Start) {
		return false
	}
	if filter.End != nil && event.OccurredAt.After(*filter.End) {
		return false
	}
	if search := strings.ToLower(strings.TrimSpace(filter.Search)); search != "" {
		value := strings.ToLower(strings.Join([]string{event.Type, event.Source, event.Summary, event.AggregateID}, " "))
		if !strings.Contains(value, search) {
			return false
		}
	}
	return true
}

func eventContextMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		traceID := strings.TrimSpace(c.GetHeader("X-Trace-ID"))
		if traceID == "" {
			traceID = eventbus.NewID()
		}
		actorID := "anonymous"
		if subject, exists := c.Get("authSubject"); exists {
			if value := strings.TrimSpace(fmt.Sprint(subject)); value != "" {
				actorID = value
			}
		}
		ctx := eventbus.WithMetadata(c.Request.Context(), &eventbus.Actor{
			Type: "user",
			ID:   actorID,
			IP:   c.ClientIP(),
		}, traceID, traceID, "")
		c.Request = c.Request.WithContext(ctx)
		c.Header("X-Trace-ID", traceID)
		c.Next()
	}
}

func publishAPIEvent(c *gin.Context, d *Deps, event eventbus.Event) {
	if d == nil || d.Events == nil {
		return
	}
	ctx := c.Request.Context()
	_ = d.Events.Publish(ctx, event)
}
