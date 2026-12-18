package nativedata

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"time"
)

// MaxNotifyBody is the host limit for one upstream notification batch.
const MaxNotifyBody = 65536

// CanNotify reports whether the host issued the notification capability. It
// does so only when its notification bridge is enabled.
func (c *Client) CanNotify() bool { return c.notifyCapability != "" }

// PushNotifyEvents posts one encoded batch and returns the host status code.
// The response body is never interpreted: the forwarder decides on the status
// alone, so a host message can never reach a notification.
func (c *Client) PushNotifyEvents(ctx context.Context, body []byte) (int, error) {
	if !c.CanNotify() || len(body) == 0 || len(body) > MaxNotifyBody {
		return 0, errors.New("native notify capability unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://native"+Prefix+"notify-events", bytes.NewReader(body))
	if err != nil {
		return 0, errors.New("invalid native notify request")
	}
	req.Header.Set("Authorization", "Bearer "+c.notifyCapability)
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return 0, errors.New("native notifications unavailable")
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	return res.StatusCode, nil
}
