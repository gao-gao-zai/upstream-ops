package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/agentwire"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type agentContextFixture struct {
	downstreamService
	rows []storage.NativeKeyAssociation
}

func (*agentContextFixture) NativeDownstreamID() uint { return 9 }
func (*agentContextFixture) NativeDataEnabled() bool  { return true }
func (f *agentContextFixture) NativeChannelContextReadOnly(_ context.Context, id int64) (*downstream.NativeChannelContext, error) {
	return &downstream.NativeChannelContext{DownstreamID: 9, ObservedAt: time.Now().UTC(), Channel: downstream.RemoteChannel{ID: id, NativeAssociationStatus: "matched", NativeCostAssociations: f.rows}}, nil
}

type agentFixture struct {
	handler  http.Handler
	db       *gorm.DB
	private  ed25519.PrivateKey
	identity agentwire.AgentIdentity
	source   *agentContextFixture
	service  *channel.Service
	account  storage.Channel
}

func agentRequest(t *testing.T, f *agentFixture, operation string, value any) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(value)
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/v1/agent/"+operation+"/10", bytes.NewReader(body))
	nonce := make([]byte, 16)
	_, err = rand.Read(nonce)
	require.NoError(t, err)
	now := time.Now().Unix()
	claims := nativeauth.AgentClaims{Version: 1, Issuer: "newapi", Audience: "upstreamops-agent", Identity: f.identity, Operation: operation, ChannelID: 10, Binding: nativeauth.NativeRequestBinding(request, body), IssuedAt: now, ExpiresAt: now + 30, Nonce: base64.RawURLEncoding.EncodeToString(nonce)}
	encoded, err := json.Marshal(claims)
	require.NoError(t, err)
	unsigned := "a1." + base64.RawURLEncoding.EncodeToString(encoded)
	request.Header.Set("X-UpstreamOps-Agent-Assertion", unsigned+"."+base64.RawURLEncoding.EncodeToString(ed25519.Sign(f.private, []byte(unsigned))))
	response := httptest.NewRecorder()
	f.handler.ServeHTTP(response, request)
	return response
}

func openAgentFixture(t *testing.T, engine string, supplierURL string) *agentFixture {
	t.Helper()
	var db *gorm.DB
	var err error
	if engine == "sqlite" {
		db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "agent.db")})
	} else {
		dsn := os.Getenv("TEST_AGENT_OPS_" + strings.ToUpper(engine) + "_DSN")
		if dsn == "" {
			t.Skip("agent database matrix DSN not configured")
		}
		driver := mysql.Open(dsn)
		if engine == "postgres" {
			driver = postgres.Open(dsn)
		}
		db, err = gorm.Open(driver, &gorm.Config{})
	}
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	versionQuery := "SELECT VERSION()"
	if engine == "sqlite" {
		versionQuery = "SELECT sqlite_version()"
	}
	var version string
	require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
	t.Logf("Agent ops database: %s %s", engine, version)
	if engine != "sqlite" {
		var name string
		query := "SELECT DATABASE()"
		if engine == "postgres" {
			query = "SELECT current_database()"
		}
		require.NoError(t, db.Raw(query).Scan(&name).Error)
		require.Equal(t, "agent_ops_test", name)
	}
	tables := []any{&storage.Channel{}, &storage.AuthSession{}, &storage.BalanceSnapshot{}, &storage.HealthTarget{}, &storage.HealthObservation{}, &storage.HealthStateTransition{}, &storage.HealthSettings{}, &storage.AgentBalanceJournal{}}
	require.NoError(t, db.Migrator().DropTable(tables...))
	if engine != "sqlite" {
		t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(tables...)) })
	}
	// Upgrade a representative prior schema, preserve its balance, then run the
	// new migration twice. The journal also receives a fresh-table creation.
	require.NoError(t, db.AutoMigrate(tables[:len(tables)-1]...))
	cipher, err := crypto.NewCipher("synthetic-agent-balance-key-12345")
	require.NoError(t, err)
	credential, err := cipher.Encrypt(`{"user_id":"42","access_token":"synthetic-existing-token"}`)
	require.NoError(t, err)
	previous := float64(3)
	account := storage.Channel{ID: 7, Name: "allowed account", Type: storage.ChannelTypeNewAPI, SiteURL: supplierURL, CredentialMode: storage.CredentialModeToken, PasswordCipher: credential, LastBalance: &previous}
	require.NoError(t, db.Create(&account).Error)
	require.NoError(t, db.AutoMigrate(tables...))
	require.NoError(t, db.AutoMigrate(tables...))
	var preserved storage.Channel
	require.NoError(t, db.First(&preserved, 7).Error)
	require.NotNil(t, preserved.LastBalance)
	assert.Equal(t, 3.0, *preserved.LastBalance)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	verifier, err := nativeauth.NewVerifier(public)
	require.NoError(t, err)
	until := time.Now().UTC().Add(time.Hour)
	source := &agentContextFixture{rows: []storage.NativeKeyAssociation{{Active: true, Reason: "matched", UpstreamChannelID: 7, UpstreamKeyID: 8, SourceVersion: strings.Repeat("a", 64), CredentialVersion: strings.Repeat("b", 64), Fingerprint: "synthetic-private-fingerprint", ValidUntil: &until}}}
	service := channel.NewService(storage.NewChannels(db), storage.NewAuthSessions(db), nil, nil, nil, cipher)
	deps := &Deps{DB: db, AgentVerifier: verifier, DownstreamSvc: source, ChannelSvc: service}
	return &agentFixture{handler: ManagedHealthHandler(deps), db: db, private: private, identity: agentwire.AgentIdentity{UserID: 1, RunID: 2, SessionID: 3, OwnerEpoch: 4, AllUpstreams: true, Permissions: []string{"downstream:read", "channels:read", "channels:operate", "health:read"}}, source: source, service: service, account: account}
}

func TestAgentBalancePrivateCommandDatabaseMatrix(t *testing.T) {
	restore := channel.AllowPrivateEgressForTest()
	defer restore()
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			var mu sync.Mutex
			paths := []string{}
			supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				paths = append(paths, r.Method+" "+r.URL.Path)
				mu.Unlock()
				switch r.URL.Path {
				case "/api/status":
					_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":500000}}`))
				case "/api/user/self":
					assert.Equal(t, "Bearer synthetic-existing-token", r.Header.Get("Authorization"))
					_, _ = w.Write([]byte(`{"success":true,"data":{"quota":2000000}}`))
				default:
					t.Errorf("unexpected supplier request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer supplier.Close()
			f := openAgentFixture(t, engine, supplier.URL)
			contextResponse := agentRequest(t, f, "context", map[string]any{})
			require.Equal(t, 200, contextResponse.Code, contextResponse.Body.String())
			assert.Contains(t, contextResponse.Body.String(), `"currency":"unknown"`)
			assert.Contains(t, contextResponse.Body.String(), `"stale":null`)
			for _, secret := range []string{"synthetic-existing-token", "fingerprint", "password", "site_url"} {
				assert.NotContains(t, contextResponse.Body.String(), secret)
			}
			prepared := agentRequest(t, f, "balance-prepare", map[string]any{})
			require.Equal(t, 200, prepared.Code, prepared.Body.String())
			var target agentwire.AgentBalanceTarget
			require.NoError(t, json.Unmarshal(prepared.Body.Bytes(), &target))
			mu.Lock()
			assert.Empty(t, paths, "context and prepare never contact supplier")
			mu.Unlock()
			command := agentwire.AgentBalanceCommand{CommandID: "synthetic-balance-command-01", ChannelID: 10, Target: target}
			response := agentRequest(t, f, "balance-refresh", command)
			require.Equal(t, 200, response.Code, response.Body.String())
			var receipt agentwire.AgentBalanceReceipt
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &receipt))
			assert.Equal(t, "succeeded", receipt.Status)
			require.NotNil(t, receipt.Balance)
			assert.Equal(t, 4.0, *receipt.Balance)
			repeated := agentRequest(t, f, "balance-refresh", command)
			require.Equal(t, 200, repeated.Code, repeated.Body.String())
			mu.Lock()
			assert.Equal(t, []string{"GET /api/status", "GET /api/user/self"}, paths)
			mu.Unlock()
			var account storage.Channel
			require.NoError(t, f.db.First(&account, 7).Error)
			require.NotNil(t, account.LastBalance)
			assert.Equal(t, 4.0, *account.LastBalance)
			var samples []storage.BalanceSnapshot
			require.NoError(t, f.db.Where("channel_id = ?", 7).Find(&samples).Error)
			require.Len(t, samples, 1)
			assert.Equal(t, 4.0, samples[0].Balance)
			// Persisted unknown commands remain unknown after a fresh handler. A client
			// cannot turn uncertain completion into a second supplier request.
			unknown := storage.AgentBalanceJournal{CommandID: "synthetic-balance-command-02", RequestVersion: agentDigest(agentwire.AgentBalanceCommand{CommandID: "synthetic-balance-command-02", ChannelID: 10, Target: target}), PrincipalVersion: agentDigest([]any{"", int64(1), int64(2), int64(3), int64(4)}), ChannelID: 10, AccountID: 7, Status: "unknown", StartedAt: time.Now().UTC(), ErrorCode: "dispatch_outcome_unknown"}
			require.NoError(t, f.db.Create(&unknown).Error)
			command.CommandID = unknown.CommandID
			response = agentRequest(t, f, "balance-refresh", command)
			require.Equal(t, 200, response.Code)
			assert.Contains(t, response.Body.String(), `"status":"unknown"`)
			mu.Lock()
			assert.Len(t, paths, 2)
			mu.Unlock()
			command.CommandID = "synthetic-balance-command-03"
			command.Target.AccountVersion = strings.Repeat("z", 64)
			assert.Equal(t, http.StatusConflict, agentRequest(t, f, "balance-refresh", command).Code)
			f.identity.OwnerEpoch++
			assert.Equal(t, http.StatusNotFound, agentRequest(t, f, "balance-receipt", map[string]string{"command_id": unknown.CommandID}).Code)
		})
	}
}

func TestAgentCannotOperateFromCostEvidence(t *testing.T) {
	// Simulate losing a previously controllable association after preparing a
	// command. The same account and credential now have accounting proof only.
	supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("a cost-only association must not authorize a supplier request")
		w.WriteHeader(http.StatusForbidden)
	}))
	defer supplier.Close()
	f := openAgentFixture(t, "sqlite", supplier.URL)
	prepared := agentRequest(t, f, "balance-prepare", map[string]any{})
	require.Equal(t, http.StatusOK, prepared.Code)
	var target agentwire.AgentBalanceTarget
	require.NoError(t, json.Unmarshal(prepared.Body.Bytes(), &target))
	f.source.rows[0].Reason = nativedata.CostOnly

	response := agentRequest(t, f, "context", map[string]any{})
	require.Equal(t, http.StatusOK, response.Code)
	var view agentwire.AgentChannelContext
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &view))
	require.Nil(t, view.Account)
	require.Nil(t, view.Balance)
	require.Empty(t, view.RelationVersion)
	require.Equal(t, http.StatusConflict, agentRequest(t, f, "balance-prepare", map[string]any{}).Code)
	command := agentwire.AgentBalanceCommand{CommandID: "synthetic-cost-only-command", ChannelID: 10, Target: target}
	require.Equal(t, http.StatusConflict, agentRequest(t, f, "balance-refresh", command).Code)
	var count int64
	require.NoError(t, f.db.Model(&storage.AgentBalanceJournal{}).Count(&count).Error)
	require.Zero(t, count)
}

func TestAgentHealthHistoryUsesHistoricalOwnershipAndSafeRows(t *testing.T) {
	f := openAgentFixture(t, "sqlite", "https://supplier.example.test")
	now := time.Now().UTC().Truncate(time.Second)
	target := storage.HealthTarget{ID: 11, DownstreamID: 9, DownstreamChannelID: 10, Name: "channel", UpstreamChannelID: 99, LastSeenAt: now}
	require.NoError(t, f.db.Create(&target).Error)
	rows := []storage.HealthObservation{
		{ID: 1, TargetID: 11, Source: "upstream", SourceRecordID: "hidden-owner", UpstreamChannelID: 99, StartedAt: now, ErrorMessage: "hidden-provider-secret"},
		{ID: 2, TargetID: 11, Source: "upstream", SourceRecordID: "visible-history", UpstreamChannelID: 7, StartedAt: now, StatusCode: 429, ErrorMessage: "Bearer synthetic-raw-secret"},
		{ID: 3, TargetID: 11, Source: "downstream", SourceRecordID: "gateway-request", StartedAt: now, Success: true},
		{ID: 4, TargetID: 11, Source: "upstream", SourceRecordID: "unknown-owner", StartedAt: now},
		{ID: 5, TargetID: 11, Source: "upstream", SourceRecordID: "at-end", UpstreamChannelID: 7, StartedAt: now.Add(time.Second)},
	}
	for i := range rows {
		rows[i].CollectedAt = now
	}
	require.NoError(t, f.db.Create(&rows).Error)
	f.identity.AllUpstreams = false
	f.identity.UpstreamIDs = []uint{7}
	query := agentwire.AgentHealthHistoryQuery{ChannelID: 10, Start: now.Add(-time.Hour).Unix(), End: now.Add(time.Second).Unix(), View: "observations", Include: []string{"error_class", "error_sample"}, Limit: 2000}
	response := agentRequest(t, f, "history", query)
	require.Equal(t, 200, response.Code, response.Body.String())
	var value agentwire.AgentHealthHistory
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &value))
	require.Len(t, value.Rows, 2)
	assert.EqualValues(t, 3, value.Rows[0].ID)
	assert.EqualValues(t, 2, value.Rows[1].ID)
	assert.Equal(t, "rate_limited", value.Rows[1].ErrorSample)
	assert.NotContains(t, response.Body.String(), "synthetic-raw-secret")
	assert.NotContains(t, response.Body.String(), "hidden-provider-secret")
	query.View = "transitions"
	response = agentRequest(t, f, "history", query)
	require.Equal(t, 200, response.Code)
	assert.Contains(t, response.Body.String(), `"status":"restricted"`)
	query.View = "trend"
	response = agentRequest(t, f, "history", query)
	require.Equal(t, 200, response.Code)
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &value))
	total := 0
	for _, row := range value.Rows {
		if row.RequestCount != nil {
			total += *row.RequestCount
		}
	}
	assert.Equal(t, 1, total, "trend uses the existing preference for downstream request evidence")
	f.source.rows = append(f.source.rows, storage.NativeKeyAssociation{Active: true, Reason: "matched", UpstreamChannelID: 99})
	response = agentRequest(t, f, "context", map[string]any{})
	require.Equal(t, 200, response.Code)
	assert.Contains(t, response.Body.String(), `"status":"restricted"`)
	assert.NotContains(t, response.Body.String(), "allowed account")
}

func TestAgentBalanceCollectorDoesNotRedirectRetryOrLogin(t *testing.T) {
	restore := channel.AllowPrivateEgressForTest()
	defer restore()
	f := openAgentFixture(t, "sqlite", "https://supplier.example.test")
	var mu sync.Mutex
	paths := []string{}
	supplier := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		http.Redirect(w, r, "/login", http.StatusTemporaryRedirect)
	}))
	defer supplier.Close()
	f.account.SiteURL = supplier.URL
	_, err := f.service.AgentReadBalance(t.Context(), &f.account)
	require.Error(t, err)
	mu.Lock()
	assert.Equal(t, []string{"/api/status"}, paths)
	mu.Unlock()
	f.account.CredentialMode = storage.CredentialModePassword
	_, err = f.service.AgentReadBalance(t.Context(), &f.account)
	require.ErrorContains(t, err, "existing_credentials_expired")
	mu.Lock()
	assert.Len(t, paths, 1)
	mu.Unlock()
	// Atomic save rolls back the balance and sample when the receipt cannot
	// transition, including a duplicated completion attempt.
	journal := storage.AgentBalanceJournal{CommandID: "synthetic-atomic-command", RequestVersion: strings.Repeat("r", 64), PrincipalVersion: strings.Repeat("p", 64), ChannelID: 10, AccountID: 7, Status: "succeeded", StartedAt: time.Now()}
	require.NoError(t, f.db.Create(&journal).Error)
	var original storage.Channel
	require.NoError(t, f.db.First(&original, 7).Error)
	a, c := storage.AgentBalanceVersions(&original, nil)
	require.Error(t, storage.CompleteAgentBalance(t.Context(), f.db, &journal, a, c, 99, time.Now()))
	var unchanged storage.Channel
	require.NoError(t, f.db.First(&unchanged, 7).Error)
	require.NotNil(t, unchanged.LastBalance)
	assert.Equal(t, 3.0, *unchanged.LastBalance)
	var samples []storage.BalanceSnapshot
	require.NoError(t, f.db.Find(&samples).Error)
	assert.Empty(t, samples)
}
