package nativedata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
)

type LogEvent struct {
	ID  int64 `json:"event_id"`
	Log Log   `json:"log"`
}
type LogEvents struct {
	SourceID     string     `json:"source_id"`
	StartedAt    int64      `json:"started_at"`
	RetainedFrom int64      `json:"retained_from"`
	GapCount     int64      `json:"gap_count"`
	ObservedAt   int64      `json:"observed_at"`
	More         bool       `json:"more"`
	Items        []LogEvent `json:"items"`
}

// Optional so established readers and the remote adapter keep their contract.
type EventsReader interface {
	LogEvents(context.Context) (*LogEvents, error)
	AckLogEvents(context.Context, string, []int64) error
	CanAckLogEvents() bool
}

func (c *Client) CanAckLogEvents() bool { return c.eventCapability != "" }
func (c *Client) LogEvents(ctx context.Context) (*LogEvents, error) {
	out := &LogEvents{}
	var err error
	if c.network != nil {
		out, err = c.network.logEvents(ctx)
		if err != nil && ctx.Err() == nil {
			// Same durable source and ACK contract, not a fallback to a different
			// deployment or best-effort log feed. A later call retries WSS.
			out = &LogEvents{}
			err = c.read(ctx, "log-events", url.Values{"wait": {"5"}}, out)
		}
	} else {
		err = c.read(ctx, "log-events", url.Values{"wait": {"5"}}, out)
	}
	if err != nil {
		return nil, err
	}
	if out.SourceID == "" || len(out.SourceID) > 64 || len(out.Items) > 128 || out.StartedAt <= 0 || out.RetainedFrom < out.StartedAt || out.ObservedAt <= 0 || out.GapCount < 0 {
		return nil, errors.New("invalid native log events")
	}
	for _, item := range out.Items {
		if item.ID <= 0 || item.Log.ID <= 0 || (item.Log.Type != 2 && item.Log.Type != 5) {
			return nil, errors.New("invalid native log event")
		}
	}
	return out, nil
}
func (c *Client) AckLogEvents(ctx context.Context, source string, ids []int64) error {
	if !c.CanAckLogEvents() || source == "" || len(source) > 64 || len(ids) < 1 || len(ids) > 128 {
		return errors.New("native event capability unavailable")
	}
	data, err := json.Marshal(struct {
		SourceID string  `json:"source_id"`
		IDs      []int64 `json:"event_ids"`
	}{source, ids})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://native"+Prefix+"log-events/ack", bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.eventCapability)
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return errors.New("native acknowledgement unavailable")
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
	if res.StatusCode != http.StatusNoContent {
		return errors.New("native acknowledgement rejected")
	}
	return nil
}
