package nativedata

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNetworkLeaseHandoffFencesOldWorker(t *testing.T) {
	var term atomic.Int64
	var releases atomic.Int32
	term.Store(17)
	host := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, Prefix+"lease", r.URL.Path)
		var in struct {
			Operation string
			Owner     string
			Term      int64
		}
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&in)) {
			return
		}
		switch in.Operation {
		case "acquire":
			assert.Zero(t, in.Term)
		case "renew":
			assert.EqualValues(t, 17, in.Term)
		case "release":
			releases.Add(1)
			assert.EqualValues(t, 17, in.Term, "never release a successor's term")
			http.Error(w, "stale owner", http.StatusConflict)
			return
		default:
			t.Errorf("unexpected operation %q", in.Operation)
			return
		}
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"owner": in.Owner, "term": term.Load(), "url": "worker", "future_field": true,
		}))
	}))
	defer host.Close()
	c := &Client{transport: host.Client().Transport.(*http.Transport)}
	n := &networkClient{
		client: c, currentOrigin: host.URL, gateways: []string{host.URL},
		owner: "network:fixture", stop: make(chan struct{}), done: make(chan struct{}),
	}
	c.network = n
	c.http = &http.Client{Transport: n}
	require.NoError(t, n.lease("acquire"))
	require.True(t, n.renewOnce())
	term.Add(1)
	require.False(t, n.renewOnce())
	req, err := http.NewRequest(http.MethodGet, "http://native"+Prefix+"capabilities", nil)
	require.NoError(t, err)
	_, err = n.RoundTrip(req)
	require.ErrorContains(t, err, "lease lost")
	// The test advances renewals synchronously instead of using the timer.
	close(n.done)
	c.Close()
	c.Close()
	require.EqualValues(t, 1, releases.Load())
}

type leaseTransport func(*http.Request) (*http.Response, error)

func (f leaseTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestNetworkLeaseCloseWaitsForInFlightRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unblock := make(chan struct{})
		var operations []string
		n := &networkClient{
			owner: "test", term: 17, stop: make(chan struct{}), done: make(chan struct{}),
		}
		n.client = &Client{http: &http.Client{Transport: leaseTransport(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			var op struct{ Operation string }
			if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
				return nil, err
			}
			operations = append(operations, op.Operation)
			if op.Operation == "renew" {
				<-unblock
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("{\"owner\":\"test\",\"term\":17}")),
			}, nil
		})}}
		go n.renew()
		synctest.Wait()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		go n.close()
		synctest.Wait()
		assert.Equal(t, []string{"renew"}, operations)
		// A second caller can block on sync.Once's mutex, which does not
		// count as durably blocked for synctest.Wait.
		go n.close()
		close(unblock)
		synctest.Wait()
		require.Equal(t, []string{"renew", "release"}, operations)
		require.True(t, n.lost)
	})
}
