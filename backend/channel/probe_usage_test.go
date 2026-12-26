package channel

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestProbeUsageBatchGuardsAccountBeforeAndAfterAuth(t *testing.T) {
	svc, cipher := testService(t)
	var auth, status, logs atomic.Int32
	var rotate atomic.Bool
	account := &storage.Channel{Name: "fixture", Type: storage.ChannelTypeNewAPI, CredentialMode: storage.CredentialModeToken}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/user/self":
			auth.Add(1)
			if rotate.Load() {
				next := *account
				next.ProbeIdentityEpoch++
				if err := svc.Channels.Update(&next); err != nil {
					t.Error(err)
				}
			}
			fmt.Fprint(w, `{"success":true,"data":{"id":1}}`)
		case "/api/status":
			status.Add(1)
			fmt.Fprint(w, `{"success":true,"data":{"quota_per_unit":200}}`)
		case "/api/log/self":
			logs.Add(1)
			fmt.Fprint(w, `{"success":true,"data":{"total":2,"items":[{"id":1,"token_id":9,"quota":10},{"id":2,"token_id":8,"quota":20}]}}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	account.SiteURL = server.URL
	enc, err := cipher.Encrypt(`{"user_id":"1","access_token":"fixture"}`)
	require.NoError(t, err)
	account.PasswordCipher = enc
	require.NoError(t, svc.Channels.Create(account))
	ctx := context.Background()
	query := connector.ProbeUsageQuery{Start: time.Unix(1, 0), End: time.Unix(100, 0), KeyIDs: []int64{8, 9}, AccountVersion: "stale"}
	_, err = svc.GetProbeUsageByKey(ctx, account.ID, query)
	require.ErrorIs(t, err, errProbeAccountChanged)
	_, err = svc.GetMarginUsageByKey(ctx, account.ID, query.AccountVersion, query.Start, query.End, query.KeyIDs)
	require.ErrorIs(t, err, errProbeAccountChanged)
	_, err = svc.GetProbeUsageForKey(ctx, account.ID, query.AccountVersion, connector.MarginUsageQuery{Start: query.Start, End: query.End, KeyID: 9})
	require.ErrorIs(t, err, errProbeAccountChanged)
	require.Zero(t, auth.Load())
	query.AccountVersion = storage.ProbeAccountVersion(account)
	results, err := svc.GetProbeUsageByKey(ctx, account.ID, query)
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Len(t, results[8].Records, 1)
	require.Equal(t, 20.0, results[8].Records[0].Quota)
	require.True(t, results[9].DisplayOnlyIDs)
	rotate.Store(true)
	_, err = svc.GetProbeUsageByKey(ctx, account.ID, query)
	require.ErrorIs(t, err, errProbeAccountChanged)
	require.EqualValues(t, 2, auth.Load())
	require.EqualValues(t, 1, status.Load())
	require.EqualValues(t, 1, logs.Load())
}

func TestProbeUsageUnsupportedSkipsAuth(t *testing.T) {
	svc, _ := testService(t)
	// No credential is present. A premature authentication attempt would fail.
	account := &storage.Channel{Name: "per-key", Type: storage.ChannelTypeSub2API, SiteURL: "https://example.invalid"}
	require.NoError(t, svc.Channels.Create(account))
	query := connector.ProbeUsageQuery{Start: time.Unix(1, 0), End: time.Unix(100, 0), KeyIDs: []int64{4}, AccountVersion: storage.ProbeAccountVersion(account)}
	_, err := svc.GetProbeUsageByKey(context.Background(), account.ID, query)
	require.ErrorIs(t, err, connector.ErrProbeUsageBatchUnsupported)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = svc.GetProbeUsageByKey(ctx, account.ID, query)
	require.ErrorIs(t, err, context.Canceled)
}
