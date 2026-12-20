package nativedata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

func (n *networkClient) lease(operation string) error {
	n.mu.RLock()
	term := n.term
	n.mu.RUnlock()
	body, _ := json.Marshal(map[string]any{"operation": operation, "owner": n.owner, "term": term})
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://native"+Prefix+"lease", bytes.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+n.client.automationCapability)
	request.Header.Set("Content-Type", "application/json")
	res, err := n.client.http.Do(request)
	if err != nil {
		return errors.New("network bridge lease unavailable")
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 2049))
	var lease struct {
		Owner string
		Term  int64
		URL   string
	}
	if res.StatusCode != 200 || err != nil || len(data) > 2048 || json.Unmarshal(data, &lease) != nil || lease.Owner != n.owner || lease.Term <= 0 {
		return errors.New("network bridge lease rejected")
	}
	// Only acquisition can establish a new term. A successful HTTP
	// response for another term cannot authorize this process to continue.
	if operation != "acquire" && lease.Term != term {
		return errors.New("network bridge lease term changed")
	}
	if operation == "acquire" {
		n.mu.Lock()
		n.term = lease.Term
		n.mu.Unlock()
	}
	return nil
}

func (n *networkClient) renew() {
	defer close(n.done)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C:
		}
		if !n.renewOnce() {
			return
		}
	}
}

func (n *networkClient) renewOnce() bool {
	if n.lease("renew") == nil {
		return true
	}
	n.mu.Lock()
	n.lost = true
	n.mu.Unlock()
	return false
}

func (n *networkClient) close() {
	n.once.Do(func() {
		close(n.stop)
		<-n.done
		n.mu.Lock()
		n.lost = true
		n.mu.Unlock()
		n.eventMu.Lock()
		if n.event != nil {
			_ = n.event.Close()
			n.event = nil
		}
		n.eventMu.Unlock()
		_ = n.lease("release")
	})
}
