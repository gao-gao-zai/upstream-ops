package channel

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestDemandProbeVerifiesModelOutput(t *testing.T) {
	const chat = connector.HealthProbeAPIFormatOpenAIChat
	const responses = connector.HealthProbeAPIFormatOpenAIResponses
	const messages = connector.HealthProbeAPIFormatAnthropicMessages
	const chatDelta = "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}\n\n"
	const responseDelta = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"OK\"}\n\n"
	const textDelta = "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n"
	const done = "data: [DONE]\n\n"
	for _, tc := range []struct {
		name, format, body string
		stream, success    bool
	}{
		{"chat stream", chat, chatDelta + done, true, true},
		{"responses stream", responses, responseDelta + "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n", true, true},
		{"messages stream", messages, textDelta + "data: {\"type\":\"message_stop\"}\n\n", true, true},
		{"chat", chat, `{"choices":[{"message":{"content":"OK"},"finish_reason":"stop"}]}`, false, true},
		{"responses", responses, `{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"OK"}]}]}`, false, true},
		{"messages", messages, `{"content":[{"type":"text","text":"OK"}],"stop_reason":"end_turn"}`, false, true},
		{"empty", chat, "", false, false},
		{"empty 204", chat, "", false, false},
		{"html", chat, "<html>login</html>", false, false},
		{"usage only", chat, `{"usage":{"prompt_tokens":4,"completion_tokens":2}}`, false, false},
		{"empty stream", chat, done, true, false},
		{"partial stream", chat, chatDelta, true, false},
		{"malformed stream", chat, chatDelta + "data: {broken\n\n" + done, true, false},
		{"error after output", chat, chatDelta + "data: {\"error\":{\"message\":\"private-text\"}}\n\n" + done, true, false},
		{"truncated", chat, chatDelta + done + strings.Repeat(":\n", healthProbeResponseLimit/2), true, false},
		{"wrong format", messages, chatDelta + done, true, false},
		{"nested failure", responses, responseDelta + "data: {\"type\":\"response.completed\",\"response\":{\"error\":{\"message\":\"private-text\"}}}\n\n", true, false},
		{"reasoning only", responses, "data: {\"type\":\"response.reasoning.delta\",\"delta\":\"OK\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{}}\n\n", true, false},
		{"incomplete", responses, responseDelta + "data: {\"type\":\"response.incomplete\"}\n\n", true, false},
		{"partial messages", messages, textDelta, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.stream {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				if tc.name == "empty 204" {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			probe := func(demand bool) *connector.HealthProbeResult {
				req := connector.HealthProbeRequest{Model: "fixture", APIFormat: tc.format, SingleAttempt: demand}
				got, err := runHealthProbe(t.Context(), server.URL, "", "fixture", req, config.UpstreamConfig{TimeoutSeconds: 5})
				require.NoError(t, err)
				return got
			}
			got := probe(true)
			require.Equal(t, tc.success, got.Success)
			require.NotContains(t, got.ErrorMessage, "private-text")
			if tc.success {
				require.NotNil(t, got.FirstTokenMS)
			} else {
				require.NotEmpty(t, got.ErrorMessage)
			}
			if tc.name == "usage only" {
				require.NotNil(t, got.CompletionTokens)
				require.EqualValues(t, 2, *got.CompletionTokens)
				require.True(t, probe(false).Success, "regular plans keep their old parser")
			}
		})
	}
}

func TestDemandProbeRejectsStaleOrChangedKeyTerms(t *testing.T) {
	svc, cipher := testService(t)
	account := createProbeTestChannel(t, svc, cipher, "https://example.invalid")
	k := &storage.HealthProbeKey{UpstreamChannelID: account.ID, UpstreamKeyID: 9, GroupKey: "code:provider", GroupName: "provider",
		AccountVersion: storage.ProbeAccountVersion(account), Budget: 1, QuotaPerUnit: 100}
	m := connector.APIKey{ID: 9, Key: "synthetic-unrelated", Status: "active", Group: "provider", Quota: 80, QuotaUsed: 20}
	require.False(t, svc.demandCredentialMatches(account, k))
	svc.cacheDemandMetadata(account, 9, m)
	require.True(t, svc.demandCredentialMatches(account, k))
	require.Nil(t, svc.NativeAPIKeyMetadata(account, 9))
	require.Empty(t, svc.NativeKeyDiagnostics())
	cached, ok := svc.demandKeyMetadata.Load(apiKeyCacheID{ChannelID: account.ID, KeyID: 9})
	require.True(t, ok)
	require.Empty(t, cached.(*nativeKeyMetadata).Metadata.Key)
	svc.demandKeyMetadata.Store(apiKeyCacheID{ChannelID: account.ID, KeyID: 9}, &nativeKeyMetadata{
		Metadata: m, AccountVersion: storage.NativeAccountVersion(account), ExpiresAt: time.Now().Add(-time.Minute),
	})
	require.False(t, svc.demandCredentialMatches(account, k))
	for _, change := range []func(*connector.APIKey){
		func(m *connector.APIKey) { m.ID++ },
		func(m *connector.APIKey) { m.Group = "other" },
		func(m *connector.APIKey) { m.Status = "unknown" },
		func(m *connector.APIKey) { m.ExpiredTime = time.Now().Add(-time.Minute).Unix() },
		func(m *connector.APIKey) { m.Quota++ },
		func(m *connector.APIKey) { m.Quota = 0 },
		func(m *connector.APIKey) { m.UnlimitedQuota = true },
		func(m *connector.APIKey) { m.CrossGroupRetry = true },
	} {
		other := m
		change(&other)
		svc.cacheDemandMetadata(account, 9, other)
		require.False(t, svc.demandCredentialMatches(account, k))
	}
	groupID := int64(4)
	account.Type = storage.ChannelTypeSub2API
	k.GroupKey, k.AccountVersion = "id:4", storage.ProbeAccountVersion(account)
	m.Group, m.GroupName, m.GroupID, m.Quota, m.QuotaUsed = "", "provider", &groupID, 1, 0.25
	svc.cacheDemandMetadata(account, 9, m)
	require.True(t, svc.demandCredentialMatches(account, k))
	m.QuotaUsed = 1
	svc.cacheDemandMetadata(account, 9, m)
	require.False(t, svc.demandCredentialMatches(account, k))
	m.QuotaUsed = 0
	k.GroupKey = "id:5"
	svc.cacheDemandMetadata(account, 9, m)
	require.False(t, svc.demandCredentialMatches(account, k))
}

func TestDemandProbeChecksKeyAgainAfterReveal(t *testing.T) {
	svc, cipher := testService(t)
	var reveals, calls atomic.Int32
	var observedAccount atomic.Pointer[storage.Channel]
	metadata := connector.APIKey{ID: 9, Status: "active", Group: "provider", Quota: 100}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			_, _ = w.Write([]byte(`{"success":true,"data":{"id":7}}`))
		case "/api/token/9/key":
			reveals.Add(1)
			changed := metadata
			changed.Group = "other"
			svc.cacheDemandMetadata(observedAccount.Load(), 9, changed)
			_, _ = w.Write([]byte(`{"success":true,"data":{"key":"synthetic-test-only"}}`))
		case "/v1/chat/completions":
			calls.Add(1)
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"OK"},"finish_reason":"stop"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	account := createProbeTestChannel(t, svc, cipher, server.URL)
	observedAccount.Store(account)
	repo := svc.Channels.ProbeKeyLifecycle()
	op := "synthetic-operation"
	record, _, err := repo.BeginProbeKeyCreate(storage.HealthProbeKey{OperationID: &op, UpstreamChannelID: account.ID,
		AccountVersion: storage.ProbeAccountVersion(account), GroupKey: "code:provider", GroupName: "provider", Budget: 1}, account.Name)
	require.NoError(t, err)
	claimed, err := repo.ClaimProbeKeyCreate(record.ID, 100)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, repo.CompleteProbeKeyCreate(record.ID, 9))
	plan, err := repo.CreateProbePlan(storage.HealthProbePlan{Name: "fixture", Enabled: true, ProbeOnly: true, Model: "fixture",
		APIFormat: connector.HealthProbeAPIFormatOpenAIChat, UpstreamChannelID: account.ID, UpstreamKeyID: 9, MaxOutputTokens: 32, ReasoningEffort: "auto"})
	require.NoError(t, err)
	now := time.Now().UTC().Truncate(time.Second)
	require.NoError(t, repo.SyncTargets(1, []storage.HealthTarget{{
		DownstreamChannelID: 12, DownstreamGroups: storage.EncodeHealthTargetGroups([]string{"group"}), Enabled: true, RemoteStatus: 1,
		UpstreamChannelID: account.ID, UpstreamGroup: "provider", UpstreamKeyID: 8, Name: "target", DemandProbePlanID: &plan.ID, DemandProbeGroup: "group",
	}}, now))
	targets, err := repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	target := targets[0]
	target.BackfillModel, target.BackfillAPIFormat = plan.Model, plan.APIFormat
	target.ProbeMaxOutputTokens, target.ProbeReasoningEffort = plan.MaxOutputTokens, plan.ReasoningEffort
	keys, err := repo.ListProbeKeys()
	require.NoError(t, err)
	require.Len(t, keys, 1)
	claimed, err = repo.ClaimDemandProbe(keys[0], target, now.Add(-time.Second), now, 4*time.Minute)
	require.NoError(t, err)
	require.True(t, claimed)
	req := connector.HealthProbeRequest{SingleAttempt: true, DemandTargetID: target.ID, DemandPlanID: plan.ID, DemandGroup: "group",
		Model: plan.Model, APIFormat: plan.APIFormat, MaxOutputTokens: plan.MaxOutputTokens, ReasoningEffort: plan.ReasoningEffort}
	_, err = svc.ProbeAPIKey(t.Context(), account.ID, 9, req)
	require.ErrorIs(t, err, connector.ErrHealthProbeUnavailable)
	require.Zero(t, reveals.Load())
	require.True(t, svc.demandKeyIDs(t.Context(), account)[9])
	svc.refreshDemandMetadata(t.Context(), account, map[int64]connector.APIKey{9: metadata})
	_, err = svc.ProbeAPIKey(t.Context(), account.ID, 9, req)
	require.ErrorIs(t, err, connector.ErrHealthProbeUnavailable)
	require.EqualValues(t, 1, reveals.Load())
	require.Zero(t, calls.Load())
	svc.refreshDemandMetadata(t.Context(), account, map[int64]connector.APIKey{9: metadata})
	got, err := svc.ProbeAPIKey(t.Context(), account.ID, 9, req)
	require.NoError(t, err)
	require.True(t, got.Success)
	require.EqualValues(t, 1, calls.Load())
	require.EqualValues(t, 1, reveals.Load())
	svc.refreshDemandMetadata(t.Context(), account, nil)
	_, err = svc.ProbeAPIKey(t.Context(), account.ID, 9, req)
	require.ErrorIs(t, err, connector.ErrHealthProbeUnavailable)
	require.EqualValues(t, 1, calls.Load())
}
