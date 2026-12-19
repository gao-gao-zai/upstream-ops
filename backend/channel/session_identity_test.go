package channel

import (
	"context"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type sessionIdentityConnector struct {
	connector.Connector
	login func()
	check func(*connector.AuthSession)
}

func (f *sessionIdentityConnector) Login(context.Context, *connector.Channel) (*connector.AuthSession, error) {
	f.login()
	return &connector.AuthSession{UserID: "42", ExpiresAt: time.Now().Add(time.Hour)}, nil
}

func (f *sessionIdentityConnector) CheckAuth(_ context.Context, _ *connector.Channel, session *connector.AuthSession) error {
	f.check(session)
	return nil
}

func TestSessionInvalidationTracksLoginIdentity(t *testing.T) {
	svc, _ := testService(t)
	username := "replacement"
	site := "https://replacement.example.test"
	extra := `{"username":"replacement","options":[1,2]}`
	equivalent := `{ "options":[1, 2], "username": "original" }`
	sameSite, name := "https://account.example.test/", "new display name"
	for _, tc := range []struct {
		name    string
		update  UpdateInput
		changed bool
	}{
		{"username", UpdateInput{Username: &username}, true},
		{"site", UpdateInput{SiteURL: &site}, true},
		{"login fields", UpdateInput{LoginExtraParams: &extra}, true},
		{"same login fields", UpdateInput{LoginExtraParams: &equivalent}, false},
		{"ordinary edit", UpdateInput{Name: &name, SiteURL: &sameSite}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, err := svc.Create(CreateInput{
				Name: tc.name, Type: storage.ChannelTypeNewAPI, SiteURL: "https://account.example.test",
				Username: "original", Password: "fixture", LoginExtraParams: `{"username":"original","options":[1,2]}`,
			})
			require.NoError(t, err)
			resolved, err := svc.Resolve(t.Context(), before)
			require.NoError(t, err)
			require.NoError(t, svc.persistSession(before.ID, &connector.AuthSession{UserID: "42", ExpiresAt: time.Now().Add(time.Hour)}))
			after, err := svc.Update(before.ID, tc.update)
			require.NoError(t, err)
			saved, err := svc.AuthSessions.FindByChannel(before.ID)
			require.NoError(t, err)
			require.Equal(t, tc.changed, saved == nil)
			require.Equal(t, tc.changed, storage.ProbeAccountVersion(before) != storage.ProbeAccountVersion(after))

			// Simulate a request that resolved the old account before Update took the session lock.
			checked := false
			conn := &sessionIdentityConnector{
				login: func() { t.Fatal("stale login must not repopulate the session cache") },
				check: func(*connector.AuthSession) { checked = true },
			}
			session, err := svc.EnsureSession(t.Context(), before, resolved, conn)
			if tc.changed {
				require.ErrorIs(t, err, errSessionAccountChanged)
				require.Nil(t, session)
				require.False(t, checked)
			} else {
				require.NoError(t, err)
				require.True(t, checked)
				require.Equal(t, "42", session.UserID)
			}
		})
	}
}

func TestWaitingSessionUsesLatestAutomaticRefresh(t *testing.T) {
	svc, _ := testService(t)
	account, err := svc.Create(CreateInput{
		Name: "rotating", Type: storage.ChannelTypeSub2API, SiteURL: "https://account.example.test",
		CredentialMode: storage.CredentialModeToken, TokenCredential: `{"access_token":"previous"}`,
	})
	require.NoError(t, err)
	resolved, err := svc.Resolve(t.Context(), account)
	require.NoError(t, err)
	current := *account
	require.NoError(t, svc.persistTokenCredential(&current, &connector.AuthSession{AccessToken: "renewed"}))
	conn := &sessionIdentityConnector{check: func(session *connector.AuthSession) {
		require.Equal(t, "renewed", session.AccessToken)
	}}
	session, err := svc.EnsureSession(t.Context(), account, resolved, conn)
	require.NoError(t, err)
	require.Equal(t, "renewed", session.AccessToken)
}

func TestManualLoginHoldsSessionLock(t *testing.T) {
	svc, _ := testService(t)
	kind := connector.ChannelType("session_test_" + uuid.NewString())
	account, err := svc.Create(CreateInput{
		Name: "manual", Type: storage.ChannelType(kind), SiteURL: "https://account.example.test",
		Username: "fixture", Password: "fixture",
	})
	require.NoError(t, err)
	connector.Register(kind, func() connector.Connector {
		return &sessionIdentityConnector{login: func() {
			lock := svc.sessionLock(account.ID)
			if lock.TryLock() {
				lock.Unlock()
				t.Fatal("manual login can race an identity update")
			}
		}}
	})
	require.NoError(t, svc.TestLogin(t.Context(), account.ID))
	saved, err := svc.AuthSessions.FindByChannel(account.ID)
	require.NoError(t, err)
	require.NotNil(t, saved)
	require.Equal(t, "42", saved.UserID)
}
