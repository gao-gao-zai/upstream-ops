package downstream

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type nativeReaderFixture struct {
	site                  string
	failure               error
	queries               []url.Values
	analytics             url.Values
	snapshots             []url.Values
	controls              bool
	configurationVersions bool
	configurationVersion  string
	logRows               []nativedata.Log
}

type nativeMatcherFixture struct {
	nativeReaderFixture
	page         nativedata.KeyMatchPage
	beforeMatch  func()
	matchRequest func(nativedata.KeyMatchRequest) (*nativedata.KeyMatchPage, error)
}

type inventoryReaderFixture struct {
	nativeReaderFixture
	read func(url.Values) (*nativedata.Snapshot, error)
}

func (f *inventoryReaderFixture) Snapshot(_ context.Context, q url.Values) (*nativedata.Snapshot, error) {
	return f.read(q)
}

func TestOrphanBindingCleanupDatabaseMatrix(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			var db *gorm.DB
			var err error
			if engine == "sqlite" {
				db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "orphan.db")})
			} else {
				dsn := os.Getenv("TEST_NATIVE_OPS_" + strings.ToUpper(engine) + "_DSN")
				if dsn == "" {
					t.Skip("test DSN not configured")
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
			if engine != "sqlite" {
				query := "SELECT DATABASE()"
				if engine == "postgres" {
					query = "SELECT current_database()"
				}
				var name string
				require.NoError(t, db.Raw(query).Scan(&name).Error)
				require.Equal(t, "native_ops_test", name)
			}
			tables := []any{&storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.AuthAuditLog{}, &storage.HealthTarget{}, &storage.HealthObservation{}, &storage.NativeKeyAssociation{}, &storage.Channel{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}}
			require.NoError(t, db.Migrator().DropTable(tables...))
			for _, table := range tables {
				require.False(t, db.Migrator().HasTable(table))
				if engine != "sqlite" {
					t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(table)) })
				}
			}
			require.NoError(t, db.AutoMigrate(tables...))
			require.NoError(t, db.AutoMigrate(tables...))
			versionQuery := "SELECT VERSION()"
			if engine == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("Orphan binding cleanup: %s %s", engine, version)
			reader := &inventoryReaderFixture{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test"}}
			reader.read = func(url.Values) (*nativedata.Snapshot, error) {
				return &nativedata.Snapshot{Channels: []nativedata.Channel{{ID: 10}}, GroupRatios: map[string]float64{}}, nil
			}
			repo := storage.NewDownstreams(db)
			service := NewService(repo, nil)
			attached, err := service.AttachNative(t.Context(), reader)
			require.NoError(t, err)
			require.True(t, attached)
			binding := storage.DownstreamKeyBinding{DownstreamID: service.nativeID, DownstreamChannelID: 20, DownstreamChannelName: "deleted channel", DownstreamGroups: `["original"]`, UpstreamChannelID: 7, UpstreamKeyID: 9, UpstreamChannelName: "supplier", UpstreamKeyName: "business key", UpstreamRatio: 1.2}
			require.NoError(t, repo.UpsertKeyBinding(&binding))
			historicalAt := time.Now().Add(-time.Hour)
			target := storage.HealthTarget{DownstreamID: service.nativeID, DownstreamChannelID: 20, Name: "historical channel", LastSeenAt: historicalAt, RetiredAt: &binding.CreatedAt}
			require.NoError(t, db.Create(&target).Error)
			observation := storage.HealthObservation{TargetID: target.ID, Source: "downstream", SourceRecordID: "historical-request", UpstreamChannelID: 7, UpstreamKeyID: 9, StartedAt: historicalAt, CollectedAt: historicalAt}
			require.NoError(t, db.Create(&observation).Error)
			association := storage.NativeKeyAssociation{DownstreamID: service.nativeID, ChannelID: 20, Epoch: "test", SourceVersion: "historical", UpstreamChannelID: 7, UpstreamKeyID: 9, ValidFrom: historicalAt}
			require.NoError(t, db.Create(&association).Error)
			previousAudit := storage.AuthAuditLog{ActorUsername: "prior", Action: "prior.action", Result: "success", DetailJSON: `{}`, CreatedAt: time.Now()}
			require.NoError(t, db.Create(&previousAudit).Error)

			orphans, err := service.ListOrphanBindings(t.Context())
			require.NoError(t, err)
			require.Len(t, orphans, 1)
			originalVersion := orphans[0].CleanupVersion
			_, err = service.UnbindChannelWithVersion(t.Context(), 20, "", "newapi:1")
			require.ErrorIs(t, err, storage.ErrKeyBindingChanged)
			binding.UpstreamKeyName = "changed metadata"
			require.NoError(t, repo.UpsertKeyBinding(&binding))
			_, err = service.UnbindChannelWithVersion(t.Context(), 20, originalVersion, "newapi:1")
			require.ErrorIs(t, err, storage.ErrKeyBindingChanged)
			currentVersion := storage.NativeRelayBindingVersion(binding)
			reader.read = func(url.Values) (*nativedata.Snapshot, error) { return nil, errors.New("snapshot unavailable") }
			_, err = service.UnbindChannelWithVersion(t.Context(), 20, currentVersion, "newapi:1")
			require.Error(t, err)
			_, err = repo.KeyBinding(t.Context(), service.nativeID, 20)
			require.NoError(t, err)
			reader.read = func(url.Values) (*nativedata.Snapshot, error) {
				return &nativedata.Snapshot{Channels: []nativedata.Channel{{ID: 10}}, GroupRatios: map[string]float64{}}, nil
			}
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("reject_cleanup_audit", func(tx *gorm.DB) {
				if tx.Statement.Table == "auth_audit_logs" {
					tx.AddError(errors.New("audit unavailable"))
				}
			}))
			_, err = service.UnbindChannelWithVersion(t.Context(), 20, currentVersion, "newapi:1")
			require.ErrorContains(t, err, "audit unavailable")
			require.NoError(t, db.Callback().Create().Remove("reject_cleanup_audit"))
			_, err = repo.KeyBinding(t.Context(), service.nativeID, 20)
			require.NoError(t, err)
			result, err := service.UnbindChannelWithVersion(t.Context(), 20, currentVersion, "newapi:1")
			require.NoError(t, err)
			require.True(t, result.Deleted)
			require.True(t, result.OrphanCleanup)
			_, err = repo.KeyBinding(t.Context(), service.nativeID, 20)
			require.ErrorIs(t, err, gorm.ErrRecordNotFound)
			for _, historical := range []any{&target, &observation, &association, &previousAudit} {
				require.NoError(t, db.First(historical).Error)
			}
			var audit storage.AuthAuditLog
			require.NoError(t, db.Where("action = ?", "downstream.binding.unbound").First(&audit).Error)
			require.Equal(t, "newapi:1", audit.ActorUsername)
			require.Contains(t, audit.DetailJSON, `"downstream_groups":"[\"original\"]"`)
			require.Contains(t, audit.DetailJSON, `"upstream_key_id":9`)
			require.Contains(t, audit.DetailJSON, `"supplier_key_deleted":false`)
			result, err = service.UnbindChannelWithVersion(t.Context(), 20, currentVersion, "newapi:1")
			require.NoError(t, err)
			require.False(t, result.Deleted)
			binding.ID = 0
			binding.UpstreamKeyID = 11
			require.NoError(t, repo.UpsertKeyBinding(&binding))
			_, err = service.UnbindChannelWithVersion(t.Context(), 20, currentVersion, "newapi:1")
			require.ErrorIs(t, err, storage.ErrKeyBindingChanged)
			binding.DownstreamChannelID = 10
			binding.ID = 0
			require.NoError(t, repo.UpsertKeyBinding(&binding))
			_, err = service.UnbindChannelWithVersion(t.Context(), 10, storage.NativeRelayBindingVersion(binding), "newapi:1")
			require.ErrorIs(t, err, ErrNativeWriteNotReady)
			require.NoError(t, db.Create(&storage.Channel{ID: 7, Name: "supplier", Type: storage.ChannelTypeNewAPI}).Error)
			businessBinding := storage.DownstreamKeyBinding{DownstreamID: service.nativeID, DownstreamChannelID: 30, DownstreamChannelName: "business channel", UpstreamChannelID: 7, UpstreamKeyID: 33}
			writes := 0
			require.NoError(t, repo.BindAvailableKey(t.Context(), &businessBinding, func() error { writes++; return nil }))
			require.Equal(t, 1, writes)
			require.NoError(t, db.Create(&storage.HealthProbeKey{UpstreamChannelID: 7, UpstreamKeyID: 44, Name: "retained dedicated key", Source: "system", State: "unused"}).Error)
			businessBinding.ID = 0
			businessBinding.DownstreamChannelID = 31
			businessBinding.UpstreamKeyID = 44
			err = repo.BindAvailableKey(t.Context(), &businessBinding, func() error { writes++; return nil })
			require.ErrorContains(t, err, "专用探测密钥")
			require.Equal(t, 1, writes, "reservation must be checked before the gateway mutation")
			_, err = repo.KeyBinding(t.Context(), service.nativeID, 31)
			require.ErrorIs(t, err, gorm.ErrRecordNotFound)
		})
	}
}

func TestNativeInventoryCompleteness(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "inventory.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.Downstream{}))
	service := NewService(storage.NewDownstreams(db), nil)
	reader := &inventoryReaderFixture{nativeReaderFixture: nativeReaderFixture{site: "https://api.example.com"}}
	attached, err := service.AttachNative(t.Context(), reader)
	require.NoError(t, err)
	require.True(t, attached)
	for _, scenario := range []string{"complete", "failed-page", "changed-groups", "changed-monitoring-groups", "missing-monitoring-groups", "invalid-cursor", "nil-page", "missing-groups"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			reader.read = func(q url.Values) (*nativedata.Snapshot, error) {
				calls++
				assert.Equal(t, "500", q.Get("limit"))
				if calls == 1 {
					assert.Equal(t, "0", q.Get("after_id"))
					return &nativedata.Snapshot{Channels: []nativedata.Channel{{ID: 10, Status: 2}}, GroupRatios: map[string]float64{"free": 0}, MonitoringGroups: []string{"free"}, NextAfterID: 10}, nil
				}
				assert.Equal(t, "10", q.Get("after_id"))
				page := &nativedata.Snapshot{Channels: []nativedata.Channel{{ID: 20}}, GroupRatios: map[string]float64{"free": 0}, MonitoringGroups: []string{"free"}}
				switch scenario {
				case "failed-page":
					return nil, errors.New("host unavailable")
				case "changed-groups":
					page.GroupRatios = map[string]float64{"other": 1}
				case "changed-monitoring-groups":
					page.MonitoringGroups = []string{}
				case "missing-monitoring-groups":
					page.MonitoringGroups = nil
				case "invalid-cursor":
					page.NextAfterID = 10
				case "nil-page":
					return nil, nil
				case "missing-groups":
					page.GroupRatios = nil
				}
				return page, nil
			}
			inventory, err := service.NativeInventory(t.Context())
			if scenario != "complete" {
				require.Error(t, err)
				assert.Nil(t, inventory, "partial inventories must never imply channel deletion")
				return
			}
			require.NoError(t, err)
			require.Len(t, inventory.Channels, 2)
			assert.Equal(t, 2, inventory.Channels[0].Status, "disabled channels still exist")
			assert.Equal(t, service.NativeDownstreamID(), inventory.DownstreamID)
			assert.Equal(t, map[string]float64{"free": 0}, inventory.GroupRatios)
			assert.Equal(t, []string{"free"}, inventory.MonitoringGroups)
		})
	}
}

func (f *nativeMatcherFixture) MatchKeys(_ context.Context, input nativedata.KeyMatchRequest) (*nativedata.KeyMatchPage, error) {
	if f.matchRequest != nil {
		return f.matchRequest(input)
	}
	if f.beforeMatch != nil {
		f.beforeMatch()
	}
	if f.failure != nil {
		return nil, f.failure
	}
	return &f.page, nil
}

func TestNativeCostOnlyInventoryAndRequestLifetime(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "cost-only.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.Channel{}, &storage.Downstream{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}))
	cipher, err := crypto.NewCipher("synthetic-observation-key")
	require.NoError(t, err)
	repo := storage.NewNativeKeys(db)
	svc := NewService(storage.NewDownstreams(db), cipher)
	svc.SetNativeKeyRepository(repo)
	reader := &nativeMatcherFixture{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test"}}
	attached, err := svc.AttachNative(t.Context(), reader)
	require.NoError(t, err)
	require.True(t, attached)
	relay := "https://relay.example.test/tenant"
	account := storage.Channel{Name: "one", Type: storage.ChannelTypeNewAPI, SiteURL: "https://management.example.test", RelayURLs: []string{relay}}
	require.NoError(t, db.Create(&account).Error)
	now := time.Now().UTC()
	item := storage.NativeKeyInventory{ChannelID: account.ID, KeyID: 18, Fingerprint: strings.Repeat("b", 64),
		Epoch: nativedata.FingerprintEpoch(cipher.NativeFingerprintKey()), AccountVersion: storage.NativeAccountVersion(&account),
		GroupName: "up", Ratio: .25, MetadataReady: true, ObservedAt: now.Add(-time.Minute), ValidUntil: now.Add(10 * time.Minute)}
	require.NoError(t, repo.Observe(t.Context(), &item))
	channels := []RemoteChannel{{ID: 10, Status: 1, Type: 24, Groups: []string{"g"}}}
	match := nativedata.ChannelKeyMatches{ChannelID: 10, Endpoint: relay, Reason: nativedata.CostOnly, CostCandidateID: item.ID,
		CostChannelType: 24, SourceVersion: strings.Repeat("c", 64), CredentialVersion: strings.Repeat("d", 64)}
	reader.matchRequest = func(input nativedata.KeyMatchRequest) (*nativedata.KeyMatchPage, error) {
		require.True(t, input.CostEvidenceV1)
		return &nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{match}}, nil
	}
	before := controlStateHash(channels, nil)
	require.NoError(t, svc.reconcileNativeKeys(t.Context(), channels))
	ch := &channels[0]
	require.Equal(t, before, controlStateHash(channels, nil))
	require.Nil(t, ch.Binding)
	require.False(t, ch.NativeBinding)
	require.Empty(t, ch.NativeAssociations)
	require.Equal(t, nativedata.CostOnly, ch.NativeAssociationStatus)
	require.Len(t, ch.NativeCostAssociations, 1)
	row := ch.NativeCostAssociations[0]
	require.Equal(t, item.AccountVersion, row.SourceVersion)
	require.NotEmpty(t, row.AuditBasis())
	public, err := json.Marshal(ch)
	require.NoError(t, err)
	require.NotContains(t, string(public), item.Fingerprint)
	require.NotContains(t, string(public), "upstream_key_id")
	selected := row.ValidFrom.Add(time.Second)
	evidence := nativedata.RelayKeyIdentity{Scope: nativedata.CostOnly, ChannelID: ch.ID, Epoch: row.Epoch, SelectedAt: selected,
		Fingerprint: row.Fingerprint, CredentialVersion: row.CredentialVersion, AliasFingerprint: strings.Repeat("a", 64)}
	request := nativedata.Log{ID: 1, Type: 2, ChannelID: ch.ID, CreatedAt: selected.Unix(), CostIdentity: &evidence}
	reader.logRows = []nativedata.Log{request}
	logs, err := svc.MarginLogs(t.Context(), selected.Add(-time.Second), selected.Add(time.Second))
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NotNil(t, logs[0].NativeBinding)
	require.Equal(t, item.KeyID, logs[0].NativeBinding.UpstreamKeyID)
	require.Equal(t, row.AuditBasis(), logs[0].NativeAuditBasis)
	require.Equal(t, item.AccountVersion, logs[0].NativeCostAccountVersion)
	for _, scenario := range []string{"wrong_scope", "retired", "expired", "other_key", "not_selected", "exclude", "old_wire", "two_identities"} {
		id, log := evidence, request
		log.CostIdentity = &id
		switch scenario {
		case "wrong_scope":
			id.Scope = ""
		case "retired":
			id.CredentialVersion = strings.Repeat("a", 64)
		case "expired":
			id.SelectedAt = *row.ValidUntil
			log.CreatedAt = id.SelectedAt.Unix()
		case "other_key":
			id.Fingerprint = strings.Repeat("d", 64)
		case "not_selected":
			id.SelectedAt = row.ValidFrom.Add(-time.Second)
		case "exclude":
			id.Scope = "exclude_only"
			log.ExclusionIdentity, log.CostIdentity = &id, nil
		case "old_wire":
			id.Scope = ""
			log.RelayKeyIdentity, log.CostIdentity = &id, nil
		case "two_identities":
			log.RelayKeyIdentity = &id
		}
		owners, err := repo.RequestAssociations(t.Context(), svc.nativeID, []nativedata.Log{log})
		require.NoError(t, err)
		require.Empty(t, owners, scenario)
	}
	require.NoError(t, repo.Invalidate(item.ChannelID, item.KeyID))
	active, err := repo.Current(t.Context(), svc.nativeID, ch.ID)
	require.NoError(t, err)
	require.Empty(t, active)
	_, err = repo.Replace(t.Context(), svc.nativeID, ch.ID, []storage.NativeKeyAssociation{row})
	require.Error(t, err, "a stale private match must not resurrect a revoked interval")
	require.NoError(t, repo.Observe(t.Context(), &item))
	match.Endpoint += "/v1"
	require.NoError(t, svc.reconcileNativeKeys(t.Context(), channels))
	require.Equal(t, "cost_endpoint_unverified", ch.NativeAssociationStatus)
	require.Empty(t, ch.NativeCostAssociations)
	match.Endpoint = relay
	override := .2
	ch.Binding = &storage.DownstreamKeyBinding{DownstreamChannelID: ch.ID, UpstreamChannelID: item.ChannelID, UpstreamKeyID: item.KeyID, UpstreamKeyGroup: "up", UpstreamRatio: .25, UpstreamRatioOverride: &override}
	require.NoError(t, svc.reconcileNativeKeys(t.Context(), channels))
	require.Equal(t, "cost_binding_conflict", ch.NativeAssociationStatus)
	require.Empty(t, ch.NativeCostAssociations)
	require.Equal(t, &override, ch.Binding.UpstreamRatioOverride)
	ch.Binding = nil
	match.Reason, match.CostCandidateID = "unsupported_provider", 0
	require.NoError(t, svc.reconcileNativeKeys(t.Context(), channels))
	require.Equal(t, "unsupported_provider", ch.NativeAssociationStatus)
	require.Nil(t, ch.Binding)
}

func TestNativeBoundRelayInventory(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "bound-relay.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.Channel{}, &storage.AuthSession{}, &storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}))
	cipher, err := crypto.NewCipher("synthetic-bound-relay-master")
	require.NoError(t, err)
	wanted := "synthetic-bound-relay-key-0001"
	reveals := 0
	mux := http.NewServeMux()
	mux.HandleFunc("/api/user/self", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"success":true,"data":{"id":1}}`)
	})
	mux.HandleFunc("/api/user/self/groups", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"success":true,"data":{"default":{"ratio":0.14}}}`)
	})
	mux.HandleFunc("/api/token/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"success":true,"data":{"items":[{"id":2166,"key":"***","group":"default","status":1}],"total":1}}`)
	})
	mux.HandleFunc("/api/token/2166/key", func(w http.ResponseWriter, r *http.Request) {
		reveals++
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]string{"key": wanted}})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	credential, err := cipher.Encrypt(`{"access_token":"synthetic-account-token","user_id":"1"}`)
	require.NoError(t, err)
	account := storage.Channel{ID: 7, Name: "management origin", Type: storage.ChannelTypeNewAPI, SiteURL: server.URL, CredentialMode: storage.CredentialModeToken, PasswordCipher: credential, MonitorEnabled: true}
	require.NoError(t, db.Create(&account).Error)
	repo := storage.NewNativeKeys(db)
	svc := NewService(storage.NewDownstreams(db), cipher)
	svc.SetNativeKeyRepository(repo)
	fp := nativedata.Fingerprint(cipher.NativeFingerprintKey(), wanted)
	reader := &nativeMatcherFixture{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test"}}
	reader.matchRequest = func(input nativedata.KeyMatchRequest) (*nativedata.KeyMatchPage, error) {
		return &nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{{ChannelID: 10, Endpoint: "https://pool.example.test", SourceVersion: strings.Repeat("a", 64), CredentialVersion: strings.Repeat("b", 64), Keys: []nativedata.KeyMatch{{Active: true, Fingerprint: fp, Reason: "inventory_missing"}}}}}, nil
	}
	attached, err := svc.AttachNative(t.Context(), reader)
	require.NoError(t, err)
	require.True(t, attached)
	require.NoError(t, db.Create(&storage.DownstreamKeyBinding{DownstreamID: svc.nativeID, DownstreamChannelID: 10, UpstreamChannelID: account.ID, UpstreamKeyID: 2166}).Error)
	upstream := channel.NewService(storage.NewChannels(db), storage.NewAuthSessions(db), nil, nil, nil, cipher)
	upstream.NativeKeys = repo
	report, err := svc.RefreshNativeKeyInventory(t.Context(), upstream)
	require.NoError(t, err)
	assert.Equal(t, 1, report.Observed)
	assert.Zero(t, report.Failures)
	assert.Equal(t, 1, reveals)
	rows, err := repo.Current(t.Context(), svc.nativeID, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "matched", rows[0].Reason)
	assert.EqualValues(t, 2166, rows[0].UpstreamKeyID)
	assert.Equal(t, 0.14, rows[0].Ratio)
}

func TestNativeKeyAssociationInventoryAndMigration(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			for _, mode := range []string{"fresh", "existing"} {
				t.Run(mode, func(t *testing.T) {
					var db *gorm.DB
					var err error
					if engine == "sqlite" {
						db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "native-keys.db")})
					} else {
						dsn := os.Getenv("TEST_NATIVE_OPS_" + strings.ToUpper(engine) + "_DSN")
						if dsn == "" {
							t.Skip("TEST_NATIVE_OPS_MYSQL_DSN not configured")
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
					tables := []any{&storage.Channel{}, &storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}, &storage.MarginFact{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}}
					if engine != "sqlite" {
						var name string
						query := "SELECT DATABASE()"
						if engine == "postgres" {
							query = "SELECT current_database()"
						}
						require.NoError(t, db.Raw(query).Scan(&name).Error)
						require.Equal(t, "native_ops_test", name)
					}
					require.NoError(t, db.Migrator().DropTable(tables...))
					for _, table := range tables {
						require.False(t, db.Migrator().HasTable(table))
						if engine != "sqlite" {
							t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(table)) })
						}
					}
					legacy := tables[:3]
					if mode == "existing" {
						require.NoError(t, db.AutoMigrate(legacy...))
						require.NoError(t, db.Migrator().DropColumn(&storage.Channel{}, "RelayURLs"))
						require.NoError(t, db.Table("channels").Create(map[string]any{"id": 6, "name": "pre-mapping account", "type": "newapi", "site_url": "https://legacy.example.test", "username": "fixture", "password_cipher": "synthetic-encrypted"}).Error)
						require.NoError(t, db.AutoMigrate(&storage.NativeKeyAssociation{}))
						for _, column := range []string{"CredentialVersion", "RechargeMultiplier", "RechargeMode"} {
							require.NoError(t, db.Migrator().DropColumn(&storage.NativeKeyAssociation{}, column))
						}
						require.NoError(t, db.Table("native_key_associations").Create(map[string]any{"id": 999, "downstream_id": 1, "channel_id": 99, "epoch": strings.Repeat("e", 64), "source_version": strings.Repeat("d", 64), "reason": "matched", "valid_from": time.Now().Add(-time.Hour)}).Error)
						require.NoError(t, db.Create(&storage.DownstreamKeyBinding{ID: 99, DownstreamID: 1, DownstreamChannelID: 11, UpstreamChannelID: 7, UpstreamKeyID: 8, UpstreamRatio: 2}).Error)
					}
					require.NoError(t, db.AutoMigrate(tables...))
					require.NoError(t, db.AutoMigrate(tables...))
					if mode == "existing" {
						var legacyAccount storage.Channel
						require.NoError(t, db.First(&legacyAccount, 6).Error)
						assert.Empty(t, legacyAccount.RelayURLs)
						assert.Equal(t, "pre-mapping account", legacyAccount.Name)
						var upgraded storage.NativeKeyAssociation
						require.NoError(t, db.First(&upgraded, 999).Error)
						assert.Empty(t, upgraded.CredentialVersion)
						assert.Nil(t, upgraded.RechargeMultiplier)
						assert.EqualValues(t, 99, upgraded.ChannelID)
					}
					require.NoError(t, db.Create(&storage.Downstream{ID: 1, Enabled: true}).Error)
					require.True(t, db.Migrator().HasIndex(&storage.DownstreamKeyBinding{}, "idx_downstream_key_binding"))
					require.True(t, db.Migrator().HasIndex(&storage.NativeKeyInventory{}, "idx_native_inventory"))
					cipher, err := crypto.NewCipher("synthetic-key-association-master")
					require.NoError(t, err)
					restarted, err := crypto.NewCipher("synthetic-key-association-master")
					require.NoError(t, err)
					require.Equal(t, cipher.NativeFingerprintKey(), restarted.NativeFingerprintKey())
					rotated, err := crypto.NewCipher("synthetic-rotated-master")
					require.NoError(t, err)
					assert.NotEqual(t, cipher.NativeFingerprintKey(), rotated.NativeFingerprintKey())
					repo := storage.NewNativeKeys(db)
					accounts := storage.NewChannels(db)
					account := storage.Channel{ID: 7, Name: "known account", Type: storage.ChannelTypeNewAPI, SiteURL: "https://relay.example.com", Username: "fixture", PasswordCipher: "synthetic-cipher"}
					require.NoError(t, accounts.Create(&account))
					material := cipher.NativeFingerprintKey()
					epoch := nativedata.FingerprintEpoch(material)
					fp := nativedata.Fingerprint(material, "synthetic-relay-key-0001")
					until := time.Now().UTC().Add(20 * time.Minute).Truncate(time.Millisecond)
					item := storage.NativeKeyInventory{ChannelID: 7, KeyID: 8, Epoch: epoch, Fingerprint: fp, AccountVersion: storage.NativeAccountVersion(&account), KeyName: "known key", GroupName: "default", Ratio: 2, MetadataReady: true, Source: "reveal", ObservedAt: time.Now().UTC(), ValidUntil: until}
					require.NoError(t, repo.Observe(context.Background(), &item))
					originalID := item.ID
					item.ID = 0
					require.NoError(t, repo.Observe(context.Background(), &item))
					found, err := repo.Find(context.Background(), 7, 8, epoch)
					require.NoError(t, err)
					assert.Equal(t, originalID, found.ID)
					rows, err := repo.Candidates(context.Background(), epoch)
					require.NoError(t, err)
					require.Len(t, rows, 1)
					service := NewService(storage.NewDownstreams(db), cipher)
					service.SetNativeKeyRepository(repo)
					service.nativeID = 1
					reader := &nativeMatcherFixture{page: nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{{ChannelID: 10, SourceVersion: strings.Repeat("a", 64), CredentialVersion: strings.Repeat("b", 64), Keys: []nativedata.KeyMatch{{Fingerprint: fp, CandidateID: found.ID, Active: true, Reason: "matched"}}}}}}
					service.native = reader
					channels := []RemoteChannel{{ID: 10, Name: "current channel"}}
					require.NoError(t, service.reconcileNativeKeys(context.Background(), channels))
					require.Equal(t, "matched", channels[0].NativeAssociationStatus)
					require.True(t, channels[0].NativeBinding)
					require.NotNil(t, channels[0].Binding)
					assert.EqualValues(t, 8, channels[0].Binding.UpstreamKeyID)
					assert.Equal(t, 2.0, channels[0].Binding.UpstreamRatio)
					require.Len(t, channels[0].NativeAssociations, 1)
					currentID := channels[0].NativeAssociations[0].ID
					require.NoError(t, service.reconcileNativeKeys(context.Background(), channels))
					assert.Equal(t, currentID, channels[0].NativeAssociations[0].ID, "repeated observations preserve interval and row ID")
					exerciseNativeRequestEvidence(t, db, repo, channels[0].NativeAssociations[0])
					exerciseNativeMarginReplacement(t, db)
					proofAt := channels[0].NativeAssociations[0].ValidFrom.Add(2 * time.Millisecond)
					billed := 1.25
					reader.logRows = []nativedata.Log{{ID: 500, Type: 2, UserID: 2, ChannelID: 10, CreatedAt: proofAt.Unix() + 1, Quota: 100, BillingBasis: "token", BilledGroupRatio: &billed, RelayKeyIdentity: &nativedata.RelayKeyIdentity{ChannelID: 10, SelectedAt: proofAt, Epoch: epoch, Fingerprint: fp, CredentialVersion: strings.Repeat("b", 64)}}}
					marginLogs, err := service.MarginLogs(context.Background(), proofAt.Add(-time.Second), proofAt.Add(2*time.Second))
					require.NoError(t, err)
					require.Len(t, marginLogs, 1)
					require.NotNil(t, marginLogs[0].NativeBinding)
					assert.EqualValues(t, 8, marginLogs[0].NativeBinding.UpstreamKeyID)
					assert.Equal(t, billed, *marginLogs[0].NativeGroupRatio)
					assert.Equal(t, "token", marginLogs[0].NativeBillingBasis)
					rawMargin, err := json.Marshal(marginLogs)
					require.NoError(t, err)
					assert.NotContains(t, string(rawMargin), fp)
					assert.NotContains(t, string(rawMargin), "NativeBinding")
					reader.logRows = nil
					raw, err := json.Marshal(channels)
					require.NoError(t, err)
					assert.NotContains(t, string(raw), fp)
					assert.NotContains(t, string(raw), epoch)
					assert.NotContains(t, string(raw), "synthetic-relay-key")
					account2 := account
					account2.ID = 9
					account2.Name = "second account"
					require.NoError(t, accounts.Create(&account2))
					item2 := item
					item2.ID = 0
					item2.ChannelID = 9
					item2.KeyID = 10
					item2.Ratio = 3
					item2.Fingerprint = nativedata.Fingerprint(material, "synthetic-relay-key-0002")
					item2.AccountVersion = storage.NativeAccountVersion(&account2)
					require.NoError(t, repo.Observe(context.Background(), &item2))
					found2, err := repo.Find(context.Background(), 9, 10, epoch)
					require.NoError(t, err)
					reader.page.Channels[0].Keys = append(reader.page.Channels[0].Keys, nativedata.KeyMatch{Fingerprint: item2.Fingerprint, CandidateID: found2.ID, Active: true, Reason: "matched"})
					require.NoError(t, service.reconcileNativeKeys(context.Background(), channels))
					assert.Equal(t, "mixed", channels[0].NativeAssociationStatus)
					assert.Nil(t, channels[0].Binding, "mixed keys cannot create a legacy single-key binding")
					reader.page.Channels[0].Keys = append(reader.page.Channels[0].Keys[:1], nativedata.KeyMatch{Active: true, Reason: "candidate_conflict"})
					require.NoError(t, service.reconcileNativeKeys(context.Background(), channels))
					assert.Equal(t, "pending", channels[0].NativeAssociationStatus)
					channels[0].Binding = &storage.DownstreamKeyBinding{ID: 99, UpstreamChannelID: 123}
					require.NoError(t, service.reconcileNativeKeys(context.Background(), channels))
					assert.Equal(t, "manual_binding", channels[0].NativeAssociationStatus)
					assert.Empty(t, channels[0].NativeAssociations)
					assert.EqualValues(t, 123, channels[0].Binding.UpstreamChannelID)
					reader.page.Channels[0].Endpoint = "https://pool.example.test/v1"
					reader.page.Channels[0].Keys = []nativedata.KeyMatch{{Fingerprint: fp, Active: true, Reason: "inventory_missing"}}
					for _, scenario := range []string{"unbound", "wrong-account", "wrong-key", "bound", "unsupported", "expired"} {
						t.Run("relay-origin-"+scenario, func(t *testing.T) {
							channels[0].Binding = &storage.DownstreamKeyBinding{DownstreamID: 1, DownstreamChannelID: 10, UpstreamChannelID: 7, UpstreamKeyID: 8}
							reader.page.Channels[0].Reason = ""
							switch scenario {
							case "unbound":
								channels[0].Binding = nil
							case "wrong-account":
								channels[0].Binding.UpstreamChannelID = 9
							case "wrong-key":
								channels[0].Binding.UpstreamKeyID = 10
							case "unsupported":
								reader.page.Channels[0].Reason = "custom_credential_headers"
							case "expired":
								require.NoError(t, repo.Invalidate(7, 8))
							}
							require.NoError(t, service.reconcileNativeKeys(t.Context(), channels))
							if scenario == "bound" {
								require.Len(t, channels[0].NativeCostAssociations, 1)
								row := channels[0].NativeCostAssociations[0]
								assert.Equal(t, "matched", row.Reason)
								assert.EqualValues(t, 7, row.UpstreamChannelID)
								assert.EqualValues(t, 8, row.UpstreamKeyID)
								exerciseNativeRequestEvidence(t, db, repo, row)
							} else {
								for _, row := range channels[0].NativeCostAssociations {
									assert.Zero(t, row.UpstreamKeyID, "a binding cannot replace fingerprint, freshness or provider checks")
								}
							}
						})
					}
					require.NoError(t, repo.Invalidate(7, 8))
					require.NoError(t, repo.Invalidate(9, 10))
					rows, err = repo.Candidates(context.Background(), epoch)
					require.NoError(t, err)
					assert.Empty(t, rows)
					rows, err = repo.Candidates(context.Background(), nativedata.FingerprintEpoch(rotated.NativeFingerprintKey()))
					require.NoError(t, err)
					assert.Empty(t, rows)
					var history int64
					require.NoError(t, db.Model(&storage.NativeKeyAssociation{}).Where("retired_at IS NOT NULL").Count(&history).Error)
					assert.GreaterOrEqual(t, history, int64(3), "changed observations retain their prior intervals")
					if mode == "existing" {
						var binding storage.DownstreamKeyBinding
						require.NoError(t, db.First(&binding, 99).Error)
						assert.EqualValues(t, 7, binding.UpstreamChannelID)
						assert.EqualValues(t, 8, binding.UpstreamKeyID)
						assert.Equal(t, 2.0, binding.UpstreamRatio)
						duplicate := binding
						duplicate.ID = 0
						require.Error(t, db.Create(&duplicate).Error)
					}
					t.Run("margin-across-key-rotation", func(t *testing.T) {
						exerciseMarginAcrossKeyRotation(t, db)
					})
				})
			}
		})
	}
}

func (f *nativeReaderFixture) Capabilities(context.Context) (*nativedata.Capabilities, error) {
	return &nativedata.Capabilities{ProtocolVersion: 1, SiteURL: f.site, Version: "test", LocalReads: true, LogIdentity: true, ConsumeLogsEnabled: true, ChannelControls: f.controls, ChannelConfigurationVersions: f.configurationVersions}, f.failure
}

func exerciseNativeRequestEvidence(t *testing.T, db *gorm.DB, repo *storage.NativeKeys, row storage.NativeKeyAssociation) {
	t.Helper()
	ctx := context.Background()
	// Use the millisecond precision shared by all supported databases so a
	// MySQL datetime(3) round-trip cannot move an exclusive interval boundary.
	at := row.ValidFrom.Add(2 * time.Millisecond).Truncate(time.Millisecond)
	base := nativedata.Log{ID: 500, ChannelID: row.ChannelID, CreatedAt: at.Unix() + 1, RelayKeyIdentity: &nativedata.RelayKeyIdentity{ChannelID: row.ChannelID, SelectedAt: at, Epoch: row.Epoch, Fingerprint: row.Fingerprint, CredentialVersion: row.CredentialVersion}}
	resolved, err := repo.RequestAssociations(ctx, 1, []nativedata.Log{base})
	require.NoError(t, err)
	require.Equal(t, row.ID, resolved[base.ID].ID)
	for _, field := range []string{"missing", "channel", "fingerprint", "epoch", "version", "future", "before"} {
		copy := base
		identity := *base.RelayKeyIdentity
		copy.RelayKeyIdentity = &identity
		switch field {
		case "missing":
			copy.RelayKeyIdentity = nil
		case "channel":
			identity.ChannelID++
		case "fingerprint":
			identity.Fingerprint = strings.Repeat("c", 64)
		case "epoch":
			identity.Epoch = strings.Repeat("c", 64)
		case "version":
			identity.CredentialVersion = strings.Repeat("c", 64)
		case "future":
			identity.SelectedAt = time.Unix(copy.CreatedAt+1, 0)
		case "before":
			identity.SelectedAt = row.ValidFrom.Add(-time.Millisecond)
		}
		resolved, err := repo.RequestAssociations(ctx, 1, []nativedata.Log{copy})
		require.NoError(t, err)
		assert.Empty(t, resolved, field)
	}
	resolved, err = repo.RequestAssociations(ctx, 2, []nativedata.Log{base})
	require.NoError(t, err)
	assert.Empty(t, resolved, "downstream scope")
	rollback := errors.New("synthetic interval rollback")
	err = db.Transaction(func(tx *gorm.DB) error {
		local := storage.NewNativeKeys(tx)
		retired := at.Add(time.Minute)
		require.NoError(t, tx.Model(&storage.NativeKeyAssociation{}).Where("id = ?", row.ID).Update("retired_at", retired).Error)
		resolved, err := local.RequestAssociations(ctx, 1, []nativedata.Log{base})
		require.NoError(t, err)
		require.Equal(t, row.ID, resolved[base.ID].ID, "retired rows still resolve requests started before replacement")
		later := base
		identity := *base.RelayKeyIdentity
		identity.SelectedAt = retired
		later.CreatedAt, later.RelayKeyIdentity = retired.Unix()+1, &identity
		resolved, err = local.RequestAssociations(ctx, 1, []nativedata.Log{later})
		require.NoError(t, err)
		assert.Empty(t, resolved, "retirement boundary is exclusive")
		duplicate := row
		duplicate.ID = 0
		require.NoError(t, tx.Create(&duplicate).Error)
		resolved, err = local.RequestAssociations(ctx, 1, []nativedata.Log{base})
		require.NoError(t, err)
		assert.Empty(t, resolved, "overlapping owners cannot establish exact historical usage")
		require.NoError(t, tx.Delete(&duplicate).Error)
		require.NoError(t, tx.Model(&storage.NativeKeyAssociation{}).Where("id = ?", row.ID).Update("valid_until", at).Error)
		resolved, err = local.RequestAssociations(ctx, 1, []nativedata.Log{base})
		require.NoError(t, err)
		assert.Empty(t, resolved, "inventory expiration boundary is exclusive")
		return rollback
	})
	require.ErrorIs(t, err, rollback)
}

func exerciseNativeMarginReplacement(t *testing.T, db *gorm.DB) {
	t.Helper()
	repo := storage.NewMargins(db)
	start := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Hour)
	legacy := storage.MarginFact{DownstreamID: 1, DownstreamChannelID: 10, BucketStart: start, BucketEnd: start.Add(time.Hour), Revenue: 7, Cost: 3, Quality: storage.MarginQualityExact, CalculationVersion: 1, SettlementStatus: "settled"}
	current := legacy
	current.BucketStart = start.Add(time.Hour)
	current.BucketEnd = start.Add(2 * time.Hour)
	current.CalculationVersion = 2
	outside := current
	outside.DownstreamID = 2
	require.NoError(t, repo.UpsertFacts([]storage.MarginFact{legacy, current, outside}))
	next := current
	next.Revenue = 9
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("native_margin_matrix_failure", func(tx *gorm.DB) {
		if tx.Statement.Schema != nil && tx.Statement.Schema.Table == "margin_facts" {
			tx.AddError(errors.New("synthetic facts failure"))
		}
	}))
	err := repo.ReplaceFacts(1, start, start.Add(2*time.Hour), []storage.MarginFact{next})
	require.NoError(t, db.Callback().Create().Remove("native_margin_matrix_failure"))
	require.Error(t, err)
	rows, err := repo.ListFacts(1, start, start.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, 7.0, rows[1].Revenue, "failed insert rolls back window deletion")
	require.NoError(t, repo.ReplaceFacts(1, start, start.Add(2*time.Hour), []storage.MarginFact{next}))
	require.NoError(t, repo.ReplaceFacts(1, start, start.Add(2*time.Hour), []storage.MarginFact{next}))
	rows, err = repo.ListFacts(1, start, start.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, 1, rows[0].CalculationVersion)
	assert.Equal(t, 7.0, rows[0].Revenue, "settled imported hour retains its original basis")
	assert.Equal(t, 9.0, rows[1].Revenue)
	other, err := repo.ListFacts(2, start, start.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, other, 1)
	assert.Equal(t, 7.0, other[0].Revenue)
	require.NoError(t, db.Where("downstream_id IN ?", []uint{1, 2}).Delete(&storage.MarginFact{}).Error)
}

func TestNativeManualAssociationDatabaseMatrix(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			var db *gorm.DB
			var err error
			if engine == "sqlite" {
				db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "manual.db")})
			} else {
				dsn := os.Getenv("TEST_NATIVE_OPS_" + strings.ToUpper(engine) + "_DSN")
				if dsn == "" {
					t.Skip("test DSN not configured")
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
			if engine != "sqlite" {
				query := "SELECT DATABASE()"
				if engine == "postgres" {
					query = "SELECT current_database()"
				}
				var name string
				require.NoError(t, db.Raw(query).Scan(&name).Error)
				require.Equal(t, "native_ops_test", name)
			}
			tables := []any{&storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.Channel{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}, &storage.AuthAuditLog{}, &storage.ExternalAPIIdempotencyRecord{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}}
			require.NoError(t, db.Migrator().DropTable(tables...))
			for _, table := range tables {
				require.False(t, db.Migrator().HasTable(table))
				if engine != "sqlite" {
					t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(table)) })
				}
			}
			require.NoError(t, db.AutoMigrate(tables...))
			require.NoError(t, db.AutoMigrate(tables...))
			var version string
			query := "SELECT VERSION()"
			if engine == "sqlite" {
				query = "SELECT sqlite_version()"
			}
			require.NoError(t, db.Raw(query).Scan(&version).Error)
			t.Logf("Manual association: %s %s", engine, version)
			cipher, err := crypto.NewCipher("synthetic-manual-association-master")
			require.NoError(t, err)
			reader := &nativeMatcherFixture{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test"}}
			service := NewService(storage.NewDownstreams(db), cipher)
			ok, err := service.AttachNative(t.Context(), reader)
			require.NoError(t, err)
			require.True(t, ok)
			repo := storage.NewNativeKeys(db)
			service.SetNativeKeyRepository(repo)
			service.nativeMatchMu.Lock()
			waitCtx, waitCancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
			require.ErrorIs(t, service.lockNativeAssociation(waitCtx), context.DeadlineExceeded)
			waitCancel()
			service.nativeMatchMu.Unlock()
			t.Run("key lifecycle impact", func(t *testing.T) { exerciseNativeKeyImpact(t, db, cipher, service.nativeID) })
			t.Run("native relay key replacement", func(t *testing.T) { exerciseNativeRelayKey(t, db, cipher, service.nativeID) })
			material := cipher.NativeFingerprintKey()
			epoch := nativedata.FingerprintEpoch(material)
			fp := nativedata.Fingerprint(material, "synthetic-manual-relay-key")
			items := []storage.NativeKeyInventory{}
			for i := range 2 {
				account := storage.Channel{ID: uint(7 + i), Name: fmt.Sprintf("account %d", i), Type: storage.ChannelTypeNewAPI, SiteURL: "https://management.example.test", RelayURLs: []string{"https://relay.example.test"}, Username: "fixture", PasswordCipher: "synthetic-unused-cipher"}
				require.NoError(t, db.Create(&account).Error)
				item := storage.NativeKeyInventory{ChannelID: account.ID, KeyID: 9, Epoch: epoch, Fingerprint: fp, AccountVersion: storage.NativeAccountVersion(&account), KeyName: "known key", GroupName: "default", Ratio: float64(i + 1), MetadataReady: true, ObservedAt: time.Now().UTC(), ValidUntil: time.Now().UTC().Add(20 * time.Minute)}
				require.NoError(t, repo.Observe(t.Context(), &item))
				items = append(items, item)
			}
			reader.page = nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{{ChannelID: 10, SourceVersion: strings.Repeat("a", 64), Keys: []nativedata.KeyMatch{{Fingerprint: fp, Active: true, Reason: "candidate_conflict", CandidateIDs: []uint{items[0].ID, items[1].ID}}}}}}
			view, err := service.NativeAssociationChoices(t.Context(), 10)
			require.NoError(t, err)
			require.Len(t, view.Entries, 1)
			require.Len(t, view.Entries[0].Choices, 2)
			encoded, err := json.Marshal(view)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), fp)
			assert.NotContains(t, string(encoded), "synthetic-unused-cipher")
			assert.NotContains(t, string(encoded), "source_version")
			command := view.Entries[0].Choices[1].Command
			command.Reason = "确认同一密钥的正确上游账号"
			body, err := json.Marshal(command)
			require.NoError(t, err)
			original, err := repo.Current(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			result, err := service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", body)
			require.NoError(t, err)
			require.False(t, result.Replayed)
			_, err = repo.Replace(t.Context(), service.nativeID, 10, original, original)
			require.Error(t, err, "a concurrent reconciliation cannot replace a confirmed interval")
			info, err := service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Equal(t, "matched", info.Channel.NativeAssociationStatus)
			require.True(t, info.Channel.NativeAssociations[0].Manual)
			require.EqualValues(t, 8, info.Channel.NativeAssociations[0].UpstreamChannelID)
			replayed, err := service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", body)
			require.NoError(t, err)
			require.True(t, replayed.Replayed)
			require.Equal(t, result.AssociationID, replayed.AssociationID)
			restarted := NewService(storage.NewDownstreams(db), cipher)
			ok, err = restarted.AttachNative(t.Context(), reader)
			require.NoError(t, err)
			require.True(t, ok)
			restarted.SetNativeKeyRepository(repo)
			replayed, err = restarted.ApplyNativeAssociation(t.Context(), 10, "newapi:1", body)
			require.NoError(t, err)
			require.True(t, replayed.Replayed, "receipt survives a worker restart")
			changed := command
			changed.Reason = "different body"
			badBody, _ := json.Marshal(changed)
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", badBody)
			require.Error(t, err)
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:2", body)
			require.Error(t, err)
			var audits []storage.AuthAuditLog
			require.NoError(t, db.Find(&audits).Error)
			require.Len(t, audits, 1)
			require.Equal(t, "newapi:1", audits[0].ActorUsername)
			require.Contains(t, audits[0].DetailJSON, command.Reason)
			require.NotContains(t, audits[0].DetailJSON, fp)
			fresh := items[1]
			fresh.ID = 0
			fresh.ValidUntil = fresh.ValidUntil.Add(time.Minute)
			require.NoError(t, repo.Observe(t.Context(), &fresh))
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.True(t, info.Channel.NativeAssociations[0].Manual, "unchanged refreshed metadata preserves manual selection")
			view, err = service.NativeAssociationChoices(t.Context(), 10)
			require.NoError(t, err)
			require.NotNil(t, view.Entries[0].Clear)
			clear := *view.Entries[0].Clear
			clear.Reason = "取消人工优先，重新自动判断"
			clearBody, _ := json.Marshal(clear)
			reader.page.Channels[0].SourceVersion = strings.Repeat("b", 64)
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", clearBody)
			require.Error(t, err, "gateway configuration changes invalidate approval")
			reader.page.Channels[0].SourceVersion = strings.Repeat("a", 64)
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", clearBody)
			require.NoError(t, err)
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Equal(t, "pending", info.Channel.NativeAssociationStatus)
			require.False(t, info.Channel.NativeAssociations[0].Manual)
			replayed, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", body)
			require.NoError(t, err)
			require.True(t, replayed.Replayed)
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.False(t, info.Channel.NativeAssociations[0].Manual, "receipt replay cannot restore old ownership")
			view, err = service.NativeAssociationChoices(t.Context(), 10)
			require.NoError(t, err)
			next := view.Entries[0].Choices[0].Command
			next.Reason = "transaction rollback fixture"
			nextBody, _ := json.Marshal(next)
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("manual_audit_failure", func(tx *gorm.DB) {
				if tx.Statement.Table == "auth_audit_logs" {
					tx.AddError(errors.New("synthetic audit failure"))
				}
			}))
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", nextBody)
			require.Error(t, err)
			require.NoError(t, db.Callback().Create().Remove("manual_audit_failure"))
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.False(t, info.Channel.NativeAssociations[0].Manual)
			var receipts int64
			require.NoError(t, db.Model(&storage.ExternalAPIIdempotencyRecord{}).Count(&receipts).Error)
			require.EqualValues(t, 2, receipts, "failed audit rolls back interval and receipt")
			require.NoError(t, db.Create(&storage.DownstreamKeyBinding{DownstreamID: service.nativeID, DownstreamChannelID: 10, UpstreamChannelID: 7, UpstreamKeyID: 9}).Error)
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", nextBody)
			require.Error(t, err, "old bindings retain priority")
			require.NoError(t, db.Where("downstream_id = ?", service.nativeID).Delete(&storage.DownstreamKeyBinding{}).Error)
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", nextBody)
			require.NoError(t, err)
			require.NoError(t, repo.Invalidate(7, 9))
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Equal(t, "pending", info.Channel.NativeAssociationStatus)
			require.False(t, info.Channel.NativeAssociations[0].Manual, "expired inventory removes manual ownership")
			view, err = service.NativeAssociationChoices(t.Context(), 10)
			require.NoError(t, err)
			require.Len(t, view.Entries[0].Choices, 1)
			guarded := view.Entries[0].Choices[0].Command
			guarded.Reason = "inventory changes before commit"
			guardedBody, _ := json.Marshal(guarded)
			calls := 0
			reader.beforeMatch = func() {
				calls++
				if calls == 2 {
					changed := fresh
					changed.ID = 0
					changed.Ratio = 9
					require.NoError(t, repo.Observe(t.Context(), &changed))
				}
			}
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", guardedBody)
			require.Error(t, err, "transaction rechecks inventory even after host state was verified")
			reader.beforeMatch = nil
			view, err = service.NativeAssociationChoices(t.Context(), 10)
			require.NoError(t, err)
			guarded = view.Entries[0].Choices[0].Command
			guarded.Reason = "confirmed before account identity changes"
			guardedBody, _ = json.Marshal(guarded)
			_, err = service.ApplyNativeAssociation(t.Context(), 10, "newapi:1", guardedBody)
			require.NoError(t, err)
			require.NoError(t, db.Model(&storage.Channel{}).Where("id = ?", 8).Update("username", "changed-account-identity").Error)
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.False(t, info.Channel.NativeAssociations[0].Manual)
			require.Equal(t, "pending", info.Channel.NativeAssociationStatus)
			reader.page.Channels[0].Reason = "duplicate_key"
			_, err = service.NativeAssociationChoices(t.Context(), 10)
			require.Error(t, err, "duplicate key slots cannot be assigned a manual owner")
		})
	}
}

type nativeRelayKeyFixture struct {
	nativeMatcherFixture
	applyCalls, recoveryCalls int
	loseReply                 bool
	receipts                  map[string]nativedata.RelayKeyResult
}

func (f *nativeRelayKeyFixture) ApplyRelayKey(_ context.Context, body []byte, key, material string) (*nativedata.RelayKeyResult, error) {
	var command nativedata.RelayKeyCommand
	if err := json.Unmarshal(body, &command); err != nil {
		return nil, err
	}
	if key == "" {
		f.recoveryCalls++
		if material != "" {
			return nil, errors.New("recovery material must be empty")
		}
		saved, exists := f.receipts[command.CommandID]
		if !exists {
			saved = nativedata.RelayKeyResult{CommandID: command.CommandID}
			f.receipts[command.CommandID] = saved
		}
		saved.Replayed = exists
		return &saved, nil
	}
	f.applyCalls++
	if material == "" {
		return nil, errors.New("missing material")
	}
	result := nativedata.RelayKeyResult{CommandID: command.CommandID, Committed: true, Verified: true, CacheSynced: true, Version: strings.Repeat("c", 64), Revision: 1}
	f.receipts[command.CommandID] = result
	if f.loseReply {
		return nil, errors.New("synthetic lost host reply")
	}
	return &result, nil
}

func exerciseNativeRelayKey(t *testing.T, db *gorm.DB, cipher *crypto.Cipher, downstreamID uint) {
	t.Helper()
	ctx := t.Context()
	repo := storage.NewNativeKeys(db)
	account := storage.Channel{ID: 99001, Name: "replacement account", Type: storage.ChannelTypeNewAPI, SiteURL: "https://management.example.test", RelayURLs: []string{"https://relay.example.test"}, PasswordCipher: "synthetic-unused-credential"}
	require.NoError(t, db.Create(&account).Error)
	defer func() { require.NoError(t, db.Delete(&account).Error) }()
	material := cipher.NativeFingerprintKey()
	key := "synthetic-next-relay-credential"
	inventory := storage.NativeKeyInventory{ChannelID: account.ID, KeyID: 91, Epoch: nativedata.FingerprintEpoch(material), Fingerprint: nativedata.Fingerprint(material, key), AccountVersion: storage.NativeAccountVersion(&account), MetadataReady: true, KeyName: "replacement key", GroupName: "default", Ratio: 1.5, ObservedAt: time.Now().UTC(), ValidUntil: time.Now().UTC().Add(20 * time.Minute)}
	require.NoError(t, repo.Observe(ctx, &inventory))
	defer func() { require.NoError(t, db.Delete(&inventory).Error) }()
	defer func() {
		require.NoError(t, db.Where("path = ?", fmt.Sprintf("native-relay-key/%d/%d", downstreamID, 10)).Delete(&storage.ExternalAPIIdempotencyRecord{}).Error)
		require.NoError(t, db.Where("action = ?", "native.relay_key.replace").Delete(&storage.AuthAuditLog{}).Error)
	}()
	reader := &nativeRelayKeyFixture{nativeMatcherFixture: nativeMatcherFixture{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test", configurationVersion: strings.Repeat("b", 64)}, page: nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{{ChannelID: 10, SourceVersion: strings.Repeat("a", 64), SingleKey: true, CompatibleCandidateIDs: []uint{inventory.ID}, Keys: []nativedata.KeyMatch{{Fingerprint: nativedata.Fingerprint(material, "synthetic-existing-relay-credential"), Active: true, Reason: "unknown"}}}}}}, receipts: map[string]nativedata.RelayKeyResult{}}
	reader.page.Channels[0].Endpoint = "https://relay.example.test"
	service := NewService(storage.NewDownstreams(db), cipher)
	service.native, service.nativeID, service.nativeRelayKeys = reader, downstreamID, true
	service.nativeRelayKeySlots = true
	service.SetNativeKeyRepository(repo)
	reveals := 0
	reveal := func(context.Context, uint, int64) (string, error) { reveals++; return key, nil }
	view, err := service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.Len(t, view.Choices, 1)
	require.Zero(t, reveals)
	command := view.Choices[0].Command
	assert.Equal(t, "https://relay.example.test", command.Endpoint, "key replacement targets the gateway relay, never the management origin")
	command.Reason = "replace for maintenance"
	body, err := json.Marshal(command)
	require.NoError(t, err)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, true, reveal)
	require.ErrorIs(t, err, ErrRelayKeyReceiptNotFound)
	require.Zero(t, reader.applyCalls)
	require.Zero(t, reveals)
	changed := command
	changed.TargetDigest = strings.Repeat("d", 64)
	badBody, _ := json.Marshal(changed)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", badBody, false, reveal)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrRelayKeyNotRegistered)
	require.Zero(t, reveals, "invalid confirmation cannot reveal a supplier key")
	changed = command
	changed.ExpiresAt = time.Now().Add(-time.Minute)
	badBody, _ = json.Marshal(changed)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", badBody, false, reveal)
	require.Error(t, err)
	require.Zero(t, reveals)
	require.NoError(t, db.Model(&account).Update("site_url", "https://changed.example.test").Error)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, reveal)
	require.Error(t, err)
	require.Zero(t, reveals, "changed account identity is rejected before reveal")
	require.NoError(t, db.Model(&account).Update("site_url", "https://management.example.test").Error)
	inventory.GroupName = "changed-group"
	require.NoError(t, repo.Observe(ctx, &inventory))
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, reveal)
	require.Error(t, err)
	require.Zero(t, reveals, "changed supplier group requires a new confirmation")
	inventory.GroupName = "default"
	require.NoError(t, repo.Observe(ctx, &inventory))
	reader.loseReply = true
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, func(ctx context.Context, accountID uint, keyID int64) (string, error) {
		require.Equal(t, account.ID, accountID)
		require.Equal(t, inventory.KeyID, keyID)
		reveals++
		inventory.UpdatedAt = time.Now().UTC()
		inventory.ObservedAt = time.Now().UTC()
		require.NoError(t, repo.Observe(ctx, &inventory))
		return key, nil
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrRelayKeyNotRegistered)
	require.Equal(t, 1, reveals)
	require.Equal(t, 1, reader.applyCalls)
	pending, err := service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.True(t, pending.Pending)
	require.Equal(t, string(body), pending.PendingBody)
	other, err := service.NativeRelayKeyChoices(ctx, 10, "newapi:2")
	require.NoError(t, err)
	require.True(t, other.Pending)
	require.Empty(t, other.PendingBody)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, reveal)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrRelayKeyNotRegistered)
	require.Equal(t, 1, reveals, "pending commands cannot re-fetch credentials")
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:2", body, true, reveal)
	require.Error(t, err)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", append(body, ' '), true, reveal)
	require.Error(t, err, "recovery preserves exact command bytes")
	// New process, expired inventory and changed host versions still allow
	// readback of the original receipt, never another supplier request.
	restarted := NewService(storage.NewDownstreams(db), cipher)
	restarted.native, restarted.nativeID, restarted.nativeRelayKeys = reader, downstreamID, true
	restarted.SetNativeKeyRepository(repo)
	require.NoError(t, repo.Invalidate(account.ID, inventory.KeyID))
	reader.page.Channels[0].SourceVersion = strings.Repeat("e", 64)
	result, err := restarted.ApplyNativeRelayKey(ctx, "newapi:1", body, true, reveal)
	require.NoError(t, err)
	require.True(t, result.Committed)
	require.Equal(t, 1, reveals)
	require.Equal(t, 1, reader.applyCalls)
	result, err = restarted.ApplyNativeRelayKey(ctx, "newapi:1", body, true, reveal)
	require.NoError(t, err)
	require.True(t, result.Replayed)
	var audits []storage.AuthAuditLog
	require.NoError(t, db.Where("action = ?", "native.relay_key.replace").Find(&audits).Error)
	require.Len(t, audits, 1)
	var journals []storage.ExternalAPIIdempotencyRecord
	require.NoError(t, db.Where("path = ?", fmt.Sprintf("native-relay-key/%d/%d", downstreamID, 10)).Find(&journals).Error)
	require.Len(t, journals, 1)
	for _, raw := range []string{audits[0].DetailJSON, journals[0].ResponseBody} {
		require.NotContains(t, raw, key)
		require.NotContains(t, raw, inventory.Fingerprint)
		require.NotContains(t, raw, nativedata.MatchMaterial(material))
	}
	// A failed reveal is still reserved. Recovery cancels the missing host
	// command and must not call the supplied reveal function.
	inventory.ValidUntil = time.Now().UTC().Add(20 * time.Minute)
	require.NoError(t, repo.Observe(ctx, &inventory))
	view, err = service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.Len(t, view.Choices, 1)
	command = view.Choices[0].Command
	command.Reason = "supplier unavailable"
	body, _ = json.Marshal(command)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, func(context.Context, uint, int64) (string, error) {
		reveals++
		return "", errors.New("synthetic supplier unavailable")
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrRelayKeyNotRegistered)
	result, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, true, reveal)
	require.NoError(t, err)
	require.False(t, result.Committed)
	require.Equal(t, 2, reveals)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, reveal)
	require.Error(t, err)
	require.Equal(t, 2, reveals)
	// Legacy bindings and unsupported credential shapes disable proposals.
	view, err = service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	command = view.Choices[0].Command
	command.Reason = "audit recovery"
	body, _ = json.Marshal(command)
	reader.loseReply = false
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("relay_key_audit_failure", func(tx *gorm.DB) {
		if tx.Statement.Table == "auth_audit_logs" {
			tx.AddError(errors.New("synthetic audit unavailable"))
		}
	}))
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, reveal)
	require.Error(t, err)
	require.NoError(t, db.Callback().Create().Remove("relay_key_audit_failure"))
	pending, err = service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.Equal(t, string(body), pending.PendingBody, "audit failure rolls back journal completion")
	result, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, true, nil)
	require.NoError(t, err)
	require.True(t, result.Committed)
	require.Equal(t, 3, reveals)
	legacy := storage.DownstreamKeyBinding{DownstreamID: downstreamID, DownstreamChannelID: 10, DownstreamGroups: `["default","vip"]`, DownstreamPriority: 12, DownstreamWeight: 34, UpstreamChannelID: account.ID, UpstreamKeyID: 91}
	require.NoError(t, db.Create(&legacy).Error)
	view, err = service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.Len(t, view.Choices, 1)
	require.NotEmpty(t, view.Choices[0].Command.BindingVersion)
	command = view.Choices[0].Command
	command.Reason = "replace legacy binding"
	body, err = json.Marshal(command)
	require.NoError(t, err)
	reader.loseReply = true
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, false, reveal)
	require.Error(t, err)
	var beforeRecovery storage.DownstreamKeyBinding
	require.NoError(t, db.First(&beforeRecovery, legacy.ID).Error)
	require.Empty(t, beforeRecovery.UpstreamKeyName)
	require.NoError(t, db.Model(&legacy).Update("upstream_key_name", "later manual edit").Error)
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, true, nil)
	require.Error(t, err, "recovery cannot overwrite a later manual binding edit")
	require.NoError(t, db.Model(&legacy).Update("upstream_key_name", "").Error)
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("relay_key_binding_audit_failure", func(tx *gorm.DB) {
		if tx.Statement.Table == "auth_audit_logs" {
			tx.AddError(errors.New("synthetic binding audit unavailable"))
		}
	}))
	_, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, true, nil)
	require.Error(t, err)
	require.NoError(t, db.Callback().Create().Remove("relay_key_binding_audit_failure"))
	require.NoError(t, db.First(&beforeRecovery, legacy.ID).Error)
	require.Empty(t, beforeRecovery.UpstreamKeyName, "binding and completion audit must commit together")
	result, err = service.ApplyNativeRelayKey(ctx, "newapi:1", body, true, nil)
	require.NoError(t, err)
	require.True(t, result.Verified)
	require.NoError(t, db.First(&legacy, legacy.ID).Error)
	require.Equal(t, inventory.KeyName, legacy.UpstreamKeyName)
	require.Equal(t, inventory.Ratio, legacy.UpstreamRatio)
	require.Equal(t, `["default","vip"]`, legacy.DownstreamGroups, "journal roundtrip preserves non-public routing groups")
	require.Equal(t, 12, legacy.DownstreamPriority)
	require.Equal(t, 34, legacy.DownstreamWeight)
	require.NoError(t, db.Delete(&legacy).Error)
	reader.page.Channels[0].SingleKey = false
	view, err = service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.Len(t, view.Choices, 1)
	require.NotEmpty(t, view.Choices[0].Command.ReplaceDigest)
	reserved := view.Choices[0].Command
	reserved.ChannelID, reserved.CommandID, reserved.Reason = 49, uuid.NewString(), "reserve for another channel"
	reservedBody, err := json.Marshal(reserved)
	require.NoError(t, err)
	require.NoError(t, repo.ReserveRelayKey(ctx, downstreamID, "newapi:2", string(reservedBody), reserved))
	view, err = service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.Empty(t, view.Choices, "another pending channel command must reserve the target Key")
	require.NoError(t, db.Where("path = ?", fmt.Sprintf("native-relay-key/%d/49", downstreamID)).Delete(&storage.ExternalAPIIdempotencyRecord{}).Error)
	probe := storage.HealthProbePlan{ProbeOnly: true, UpstreamChannelID: account.ID, UpstreamKeyID: inventory.KeyID}
	require.NoError(t, db.Create(&probe).Error)
	defer func() { require.NoError(t, db.Delete(&probe).Error) }()
	view, err = service.NativeRelayKeyChoices(ctx, 10, "newapi:1")
	require.NoError(t, err)
	require.Empty(t, view.Choices)
}

func exerciseNativeKeyImpact(t *testing.T, db *gorm.DB, cipher *crypto.Cipher, downstreamID uint) {
	t.Helper()
	account := storage.Channel{ID: 42, Name: "impact account", Type: storage.ChannelTypeNewAPI, SiteURL: "https://relay.example.test", Username: "impact", PasswordCipher: "synthetic-impact-cipher"}
	require.NoError(t, db.Create(&account).Error)
	defer func() { require.NoError(t, db.Delete(&account).Error) }()
	repo := storage.NewNativeKeys(db)
	material := cipher.NativeFingerprintKey()
	fp := nativedata.Fingerprint(material, "synthetic-impact-relay-key")
	inventory := storage.NativeKeyInventory{ChannelID: account.ID, KeyID: 43, Epoch: nativedata.FingerprintEpoch(material), Fingerprint: fp, AccountVersion: storage.NativeAccountVersion(&account), KeyName: "impact key", GroupName: "default", Ratio: 1, MetadataReady: true, ObservedAt: time.Now().UTC(), ValidUntil: time.Now().UTC().Add(20 * time.Minute)}
	require.NoError(t, repo.Observe(t.Context(), &inventory))
	defer func() { require.NoError(t, db.Delete(&inventory).Error) }()
	reader := &nativeMatcherFixture{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test"}, page: nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{{ChannelID: 10, SourceVersion: strings.Repeat("a", 64), Reason: "duplicate_key", Keys: []nativedata.KeyMatch{{Fingerprint: fp, CandidateID: inventory.ID, Active: true}, {Fingerprint: fp, CandidateID: inventory.ID, Active: false}, {Reason: "masked_or_structured_key"}}}}}}
	service := NewService(storage.NewDownstreams(db), cipher)
	service.native, service.nativeID = reader, downstreamID
	service.SetNativeKeyRepository(repo)
	binding := storage.DownstreamKeyBinding{DownstreamID: downstreamID, DownstreamChannelID: 11, DownstreamChannelName: "retained legacy", UpstreamChannelID: account.ID, UpstreamKeyID: inventory.KeyID}
	_, err := service.LiveAPIKeyInUse(t.Context(), account.ID, inventory.KeyID+1, "sk-synthetic-impact-relay-key")
	require.Error(t, err, "unknown slots block destructive operations")
	original := reader.page.Channels[0].Keys
	reader.page.Channels[0].Keys = original[1:2]
	used, err := service.LiveAPIKeyInUse(t.Context(), account.ID, inventory.KeyID+1, "sk-synthetic-impact-relay-key")
	require.NoError(t, err)
	require.True(t, used, "inactive slots with a different prefix remain in use even without inventory")
	used, err = service.LiveAPIKeyInUse(t.Context(), account.ID, inventory.KeyID+1, "another-synthetic-impact-relay-key")
	require.NoError(t, err)
	require.False(t, used)
	reader.page.Channels[0].Keys = original
	require.NoError(t, db.Create(&binding).Error)
	defer func() { require.NoError(t, db.Delete(&binding).Error) }()
	view, err := service.NativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID)
	require.NoError(t, err)
	require.True(t, view.IdentityFresh)
	require.Equal(t, 1, view.UnknownChannels)
	require.Equal(t, []NativeKeyImpactChannel{{ChannelID: 10, ChannelName: "current channel", Status: 1, KeySlots: 2, ActiveSlots: 1}, {ChannelID: 11, ChannelName: "retained legacy", LegacyBinding: true}}, view.Channels)
	encoded, err := json.Marshal(view)
	require.NoError(t, err)
	for _, secret := range []string{fp, inventory.AccountVersion, "synthetic", "source_version", "material"} {
		require.NotContains(t, string(encoded), secret)
	}
	require.NoError(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, view.Confirmation))
	require.Error(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID+1, view.Confirmation), "confirmation binds the exact supplier key")
	changed := view.Confirmation
	changed.ExpiresAt = time.Now().Add(10 * time.Minute)
	require.Error(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, changed))
	changed.ExpiresAt = time.Now().Add(-time.Minute)
	require.Error(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, changed))
	reader.page.Channels[0].SourceVersion = strings.Repeat("b", 64)
	require.Error(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, view.Confirmation))
	reader.page.Channels[0].SourceVersion = strings.Repeat("a", 64)
	require.NoError(t, db.Model(&binding).Update("upstream_key_group", "changed").Error)
	require.Error(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, view.Confirmation), "legacy binding changes are part of the confirmation")
	view, err = service.NativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID)
	require.NoError(t, err)
	require.NoError(t, repo.Invalidate(account.ID, inventory.KeyID))
	require.Error(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, view.Confirmation))
	view, err = service.NativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID)
	require.NoError(t, err)
	require.False(t, view.IdentityFresh)
	require.Len(t, view.Channels, 2, "invalidated cached keys still warn about possible usage")
	require.NoError(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, view.Confirmation))
	require.NoError(t, db.Model(&account).Update("username", "changed identity").Error)
	require.Error(t, service.ValidateNativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID, view.Confirmation))
	view, err = service.NativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID)
	require.NoError(t, err)
	require.False(t, view.IdentityFresh)
	require.Len(t, view.Channels, 1, "changed supplier identity cannot reuse cached key ownership")
	require.True(t, view.Channels[0].LegacyBinding)
	require.NoError(t, db.Delete(&inventory).Error)
	view, err = service.NativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID)
	require.NoError(t, err)
	require.False(t, view.IdentityFresh, "missing inventory must not imply no impact")
	require.Len(t, view.Channels, 1)
	reader.failure = errors.New("host unavailable")
	_, err = service.NativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID)
	require.Error(t, err)
	reader.failure = nil
	reader.page.Channels = nil
	_, err = service.NativeAPIKeyImpact(t.Context(), account.ID, inventory.KeyID)
	require.Error(t, err, "missing channels never produce a zero-impact confirmation")
	var associationCount int64
	require.NoError(t, db.Model(&storage.NativeKeyAssociation{}).Count(&associationCount).Error)
	require.Zero(t, associationCount, "impact checks do not reconcile or write ownership")
}
func (f *nativeReaderFixture) Snapshot(_ context.Context, q url.Values) (*nativedata.Snapshot, error) {
	f.snapshots = append(f.snapshots, q)
	items := []nativedata.Channel{}
	after, _ := strconv.ParseInt(q.Get("after_id"), 10, 64)
	if after < 10 {
		items = append(items, nativedata.Channel{ID: 10, Name: "current channel", Type: 1, Status: 1, Group: "default", Models: "claude", ConfigurationVersion: f.configurationVersion})
	}
	return &nativedata.Snapshot{Channels: items, GroupRatios: map[string]float64{"default": 2}}, f.failure
}

func TestNativeChannelContextDatabaseMatrix(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			var db *gorm.DB
			var err error
			if engine == "sqlite" {
				db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "context.db")})
			} else {
				dsn := os.Getenv("TEST_NATIVE_OPS_" + strings.ToUpper(engine) + "_DSN")
				if dsn == "" {
					t.Skip("test DSN not configured")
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
			var databaseVersion string
			versionQuery := "SELECT sqlite_version()"
			if engine != "sqlite" {
				versionQuery = "SELECT VERSION()"
			}
			require.NoError(t, db.Raw(versionQuery).Scan(&databaseVersion).Error)
			t.Logf("Context storage: %s %s", engine, databaseVersion)
			if engine != "sqlite" {
				var name string
				statement := "SELECT DATABASE()"
				if engine == "postgres" {
					statement = "SELECT current_database()"
				}
				require.NoError(t, db.Raw(statement).Scan(&name).Error)
				require.Equal(t, "native_context_test", name)
			}
			tables := []any{&storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.NativeKeyInventory{}, &storage.NativeKeyAssociation{}, &storage.Channel{}, &storage.HealthTarget{}, &storage.HealthSnapshot{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}}
			require.NoError(t, db.Migrator().DropTable(tables...))
			for _, table := range tables {
				require.False(t, db.Migrator().HasTable(table))
				if engine != "sqlite" {
					t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(table)) })
				}
			}
			require.NoError(t, db.AutoMigrate(tables...))
			require.NoError(t, db.AutoMigrate(tables...))
			cipher, err := crypto.NewCipher("synthetic-native-context-master")
			require.NoError(t, err)
			reader := &nativeMatcherFixture{nativeReaderFixture: nativeReaderFixture{site: "https://gateway.example.test"}}
			service := NewService(storage.NewDownstreams(db), cipher)
			ok, err := service.AttachNative(t.Context(), reader)
			require.NoError(t, err)
			require.True(t, ok)
			service.SetNativeKeyRepository(storage.NewNativeKeys(db))
			version := strings.Repeat("a", 64)
			reader.page = nativedata.KeyMatchPage{Channels: []nativedata.ChannelKeyMatches{{ChannelID: 10, SourceVersion: version, Keys: []nativedata.KeyMatch{{Fingerprint: strings.Repeat("b", 64), Active: true, Reason: "inventory_missing"}}}}}
			readOnlyInfo, err := service.NativeChannelContextReadOnly(t.Context(), 10)
			require.NoError(t, err)
			assert.Equal(t, "pending", readOnlyInfo.Channel.NativeAssociationStatus)
			unwritten, err := service.nativeKeys.Current(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			assert.Empty(t, unwritten, "a context query must not create association observations")
			info, err := service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.EqualValues(t, 10, info.Channel.ID)
			require.Equal(t, url.Values{"after_id": {"9"}, "limit": {"1"}}, reader.snapshots[0])
			require.Equal(t, "pending", info.Channel.NativeAssociationStatus)
			require.Len(t, info.Channel.NativeAssociations, 1)
			associationID := info.Channel.NativeAssociations[0].ID
			account := storage.Channel{ID: 7, Name: "known account", Type: storage.ChannelTypeNewAPI, SiteURL: "https://relay.example.test", Username: "fixture", PasswordCipher: "synthetic-account-cipher"}
			require.NoError(t, db.Create(&account).Error)
			inventory := storage.NativeKeyInventory{ChannelID: 7, KeyID: 8, Epoch: nativedata.FingerprintEpoch(cipher.NativeFingerprintKey()), Fingerprint: strings.Repeat("b", 64), AccountVersion: storage.NativeAccountVersion(&account), KeyName: "known key", GroupName: "supplier-group", Ratio: 1.234567, MetadataReady: true, ObservedAt: time.Now().UTC(), ValidUntil: time.Now().UTC().Add(time.Hour)}
			require.NoError(t, service.nativeKeys.Observe(t.Context(), &inventory))
			reader.page.Channels[0].Keys[0].CandidateID = inventory.ID
			reader.page.Channels[0].Keys[0].Reason = "matched"
			beforeReadOnly, err := service.nativeKeys.Current(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			readOnlyInfo, err = service.NativeChannelContextReadOnly(t.Context(), 10)
			require.NoError(t, err)
			assert.Equal(t, "matched", readOnlyInfo.Channel.NativeAssociationStatus)
			assert.Equal(t, "known account", readOnlyInfo.Channel.NativeAssociations[0].UpstreamChannelName)
			afterReadOnly, err := service.nativeKeys.Current(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			assert.Equal(t, beforeReadOnly, afterReadOnly, "read-only matching must neither retire nor reconcile persisted rows")
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Equal(t, "matched", info.Channel.NativeAssociationStatus)
			require.Equal(t, 1.234567, info.Channel.NativeAssociations[0].Ratio)
			require.Equal(t, "known account", info.Channel.NativeAssociations[0].UpstreamChannelName)
			require.NoError(t, service.nativeKeys.Invalidate(7, 8))
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Equal(t, "unavailable", info.Channel.NativeAssociationStatus)
			require.Empty(t, info.Channel.NativeAssociations, "expired observations cannot supply stale ratios")
			reader.page.Channels[0].Keys[0].CandidateID = 0
			reader.page.Channels[0].Keys[0].Reason = "inventory_missing"
			require.NoError(t, service.items.UpsertKeyBinding(&storage.DownstreamKeyBinding{DownstreamID: service.nativeID, DownstreamChannelID: 10, UpstreamChannelID: 7, UpstreamKeyID: 8, UpstreamChannelName: "existing account", UpstreamRatio: 1.234567}))
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Equal(t, "manual_binding", info.Channel.NativeAssociationStatus)
			require.NotNil(t, info.Channel.Binding)
			require.Equal(t, 1.234567, info.Channel.Binding.UpstreamRatio)
			require.Empty(t, info.Channel.NativeAssociations)
			for _, id := range []int64{9, 11} {
				_, err = service.NativeChannelContext(t.Context(), id)
				require.ErrorIs(t, err, gorm.ErrRecordNotFound)
			}
			reader.failure = errors.New("synthetic source disconnected")
			_, err = service.NativeChannelContext(t.Context(), 10)
			require.Error(t, err)
			reader.failure = nil
			require.NoError(t, service.items.DeleteKeyBinding(service.nativeID, 10))
			info, err = service.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Len(t, info.Channel.NativeAssociations, 1)
			require.NotEqual(t, associationID, info.Channel.NativeAssociations[0].ID)
			restarted := NewService(storage.NewDownstreams(db), cipher)
			_, err = restarted.AttachNative(t.Context(), reader)
			require.NoError(t, err)
			restarted.SetNativeKeyRepository(storage.NewNativeKeys(db))
			replayed, err := restarted.NativeChannelContext(t.Context(), 10)
			require.NoError(t, err)
			require.Equal(t, info.Channel.NativeAssociations[0].ID, replayed.Channel.NativeAssociations[0].ID)
			require.Equal(t, service.nativeID, info.DownstreamID)
			zeroBalance := float64(0)
			at := time.Now().UTC().Truncate(time.Second)
			require.NoError(t, db.Model(&account).Updates(map[string]any{"last_balance": zeroBalance, "last_balance_at": at, "last_error": "synthetic-diagnostic-secret"}).Error)
			balances, err := storage.NewChannels(db).AccountBalanceRecords(t.Context(), []uint{7})
			require.NoError(t, err)
			require.Len(t, balances, 1)
			require.NotNil(t, balances[0].LastBalance)
			require.Equal(t, zeroBalance, *balances[0].LastBalance)
			require.True(t, at.Equal(*balances[0].LastBalanceAt))
			serialized, err := json.Marshal(balances)
			require.NoError(t, err)
			require.NotContains(t, string(serialized), "synthetic")
			require.NotContains(t, string(serialized), "username")
			balances, err = storage.NewChannels(db).AccountBalanceRecords(t.Context(), nil)
			require.NoError(t, err)
			require.Empty(t, balances)
			targets := []storage.HealthTarget{
				{ID: 40, DownstreamID: service.nativeID, DownstreamChannelID: 10, Name: "selected", UpstreamChannelID: 7, Enabled: true, LastSeenAt: at, LastCollectedAt: &at},
				{ID: 41, DownstreamID: 99, DownstreamChannelID: 10, Name: "foreign target", Enabled: true, LastSeenAt: at},
			}
			require.NoError(t, db.Create(&targets).Error)
			availability := float64(0)
			snapshots := []storage.HealthSnapshot{
				{TargetID: 40, State: storage.HealthStateOpen, Reason: "synthetic-hidden-reason", Availability: &availability, RequestCount: 2, FailureCount: 2, DownstreamCount: 2, WindowStart: at.Add(-time.Minute), WindowEnd: at, EvaluatedAt: at, StateSince: at, ObservedAt: &at},
				{TargetID: 41, State: storage.HealthStateHealthy, WindowStart: at.Add(-time.Minute), WindowEnd: at, EvaluatedAt: at, StateSince: at},
			}
			require.NoError(t, db.Create(&snapshots).Error)
			healthRepo := storage.NewHealth(db)
			healthRecord, err := healthRepo.NativeChannelRecord(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			require.EqualValues(t, 40, healthRecord.TargetID)
			require.Equal(t, storage.HealthStateOpen, healthRecord.Snapshot.State)
			require.Equal(t, float64(0), *healthRecord.Snapshot.Availability)
			require.Nil(t, healthRecord.Snapshot.TTFTP95MS, "missing timing cannot become zero latency")
			require.NoError(t, db.Model(&storage.HealthSnapshot{}).Where("target_id = ?", 40).Update("TTFTP95MS", 125).Error)
			healthRecord, err = healthRepo.NativeChannelRecord(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			require.EqualValues(t, 125, *healthRecord.Snapshot.TTFTP95MS)
			serialized, err = json.Marshal(healthRecord)
			require.NoError(t, err)
			require.NotContains(t, string(serialized), "synthetic")
			require.NotContains(t, string(serialized), "upstream_channel_id")
			_, err = healthRepo.NativeChannelRecord(t.Context(), service.nativeID, 11)
			require.ErrorIs(t, err, gorm.ErrRecordNotFound)
			_, err = healthRepo.NativeChannelRecord(t.Context(), 0, 10)
			require.ErrorIs(t, err, gorm.ErrRecordNotFound)
			require.NoError(t, db.Delete(&storage.HealthSnapshot{}, "target_id = ?", 40).Error)
			healthRecord, err = healthRepo.NativeChannelRecord(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			require.Nil(t, healthRecord.Snapshot, "target without snapshot is not healthy")
			require.NoError(t, db.Model(&targets[0]).Update("retired_at", at).Error)
			healthRecord, err = healthRepo.NativeChannelRecord(t.Context(), service.nativeID, 10)
			require.NoError(t, err)
			require.NotNil(t, healthRecord.RetiredAt)
			cancelled, cancel := context.WithCancel(t.Context())
			cancel()
			_, err = healthRepo.NativeChannelRecord(cancelled, service.nativeID, 10)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}
func (f *nativeReaderFixture) Pricing(context.Context) (*nativedata.Pricing, error) {
	return &nativedata.Pricing{QuotaPerUnit: 100, GroupRatios: map[string]float64{"default": 2}}, f.failure
}
func (f *nativeReaderFixture) Analytics(_ context.Context, q url.Values) (*nativedata.Analytics, error) {
	f.analytics = q
	out := &nativedata.Analytics{QuotaPerUnit: 100, PeriodConsumedQuota: 300}
	out.Users.Total = 2
	out.Users.Active = 1
	out.Users.BalanceQuota = 200
	out.Users.UsedQuota = 400
	out.Channels.Total = 1
	out.Channels.Enabled = 1
	return out, f.failure
}
func (f *nativeReaderFixture) Logs(_ context.Context, q url.Values) (*nativedata.LogPage, error) {
	f.queries = append(f.queries, q)
	if f.failure != nil {
		return nil, f.failure
	}
	if f.logRows != nil {
		return &nativedata.LogPage{Items: f.logRows}, nil
	}
	if q.Get("after_id") == "0" {
		return &nativedata.LogPage{Items: []nativedata.Log{}, NextAfterID: 1000}, nil
	}
	kind, _ := strconv.Atoi(q.Get("type"))
	created, _ := strconv.ParseInt(q.Get("start"), 10, 64)
	return &nativedata.LogPage{Items: []nativedata.Log{{ID: created + int64(kind), Type: kind, UserID: 2, CreatedAt: created, ChannelID: 10, Group: "default", ModelName: "claude", RequestID: "top-level-request", Quota: 100, ErrorClass: "authentication"}}}, nil
}

type deniedNativeHTTP struct{ t *testing.T }

func (d deniedNativeHTTP) RoundTrip(*http.Request) (*http.Response, error) {
	d.t.Error("native source attempted remote HTTP fallback")
	return nil, errors.New("forbidden")
}

func TestNativeDownstreamAdoptionAndReads(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			for _, mode := range []string{"fresh", "migrated-self", "foreign"} {
				t.Run(mode, func(t *testing.T) {
					var db *gorm.DB
					var err error
					if engine == "sqlite" {
						db, err = storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "ops.db")})
					} else {
						env := "TEST_NATIVE_OPS_" + strings.ToUpper(engine) + "_DSN"
						dsn := os.Getenv(env)
						if dsn == "" {
							t.Skip(env + " not configured")
						}
						var driver gorm.Dialector = mysql.Open(dsn)
						nameQuery := "SELECT DATABASE()"
						if engine == "postgres" {
							driver, nameQuery = postgres.Open(dsn), "SELECT current_database()"
						}
						db, err = gorm.Open(driver, &gorm.Config{})
						require.NoError(t, err)
						var name string
						require.NoError(t, db.Raw(nameQuery).Scan(&name).Error)
						require.Equal(t, "native_ops_test", name)
					}
					require.NoError(t, err)
					sqlDB, err := db.DB()
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
					tables := []any{&storage.Downstream{}, &storage.DownstreamKeyBinding{}, &storage.Channel{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.HealthProbeKeyAssignment{}}
					require.NoError(t, db.Migrator().DropTable(tables...))
					if engine != "sqlite" {
						for _, table := range tables {
							t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(table)) })
						}
					}
					require.NoError(t, db.AutoMigrate(tables...))
					cipher, err := crypto.NewCipher("synthetic-local-data-test-key")
					require.NoError(t, err)
					repo := storage.NewDownstreams(db)
					service := NewService(repo, cipher)
					reader := &nativeReaderFixture{site: "https://api.example.com"}
					var original *storage.Downstream
					if mode != "fresh" {
						site := "https://API.example.com/"
						if mode == "foreign" {
							site = "https://other.example.com"
						}
						original, err = service.Save(SaveInput{Name: "migrated", SiteURL: site, UserID: "1", AccessToken: "synthetic-old-token", Enabled: true, ExcludedUserIDsSet: true, ExcludedUserIDs: []string{"2"}, ExcludeMargin: true, ExcludeTotalBalance: true})
						require.NoError(t, err)
						require.NoError(t, repo.UpsertKeyBinding(&storage.DownstreamKeyBinding{DownstreamID: original.ID, DownstreamChannelID: 10, DownstreamChannelName: "previous name", UpstreamChannelID: 7, UpstreamKeyID: 9}))
						original, err = repo.Get()
						require.NoError(t, err)
					}
					attached, err := service.AttachNative(context.Background(), reader)
					require.NoError(t, err)
					if mode == "foreign" {
						assert.False(t, attached)
						assert.Zero(t, service.NativeDownstreamID())
						current, err := service.Get()
						require.NoError(t, err)
						assert.Equal(t, *original, *current)
						return
					}
					require.True(t, attached)
					service.http = &http.Client{Transport: deniedNativeHTTP{t: t}}
					current, err := service.Get()
					require.NoError(t, err)
					assert.Equal(t, current.ID, service.NativeDownstreamID())
					if original != nil {
						assert.Equal(t, *original, *current)
					} else {
						assert.Equal(t, "newapi-native", current.Type)
						assert.Empty(t, current.AccessTokenCipher)
					}
					channels, err := service.ListChannels(context.Background())
					require.NoError(t, err)
					require.Len(t, channels, 1)
					assert.EqualValues(t, 2, channels[0].DownstreamGroupRatios["default"])
					if original != nil {
						require.NotNil(t, channels[0].Binding)
						assert.EqualValues(t, 7, channels[0].Binding.UpstreamChannelID)
					}
					pricing, err := service.MarginPricing(context.Background())
					require.NoError(t, err)
					assert.EqualValues(t, 100, pricing.QuotaPerUnit)
					summary, err := service.Summary(context.Background(), 7)
					require.NoError(t, err)
					assert.EqualValues(t, 2, summary.TotalBalance)
					assert.EqualValues(t, 3, summary.PeriodConsumed)
					if original != nil {
						assert.Equal(t, "2", reader.analytics.Get("exclude"))
						assert.Equal(t, "1", reader.analytics.Get("exclude_balance"))
						assert.Empty(t, reader.analytics.Get("exclude_consumed"))
					}
					start := time.Unix(100, 0)
					end := start.Add(25 * time.Hour)
					health, complete, err := service.HealthLogsPartial(context.Background(), start, end)
					require.NoError(t, err)
					assert.True(t, complete)
					require.Len(t, health, 4)
					assert.Equal(t, "top-level-request", health[0].RequestID)
					assert.Empty(t, health[0].Content)
					assert.Equal(t, "authentication", health[0].ErrorClass)
					for _, q := range reader.queries {
						from, _ := strconv.ParseInt(q.Get("start"), 10, 64)
						to, _ := strconv.ParseInt(q.Get("end"), 10, 64)
						assert.LessOrEqual(t, to-from, int64(86400))
					}
					margin, err := service.MarginLogs(context.Background(), start, end)
					require.NoError(t, err)
					if original != nil {
						assert.Empty(t, margin)
					} else {
						assert.Len(t, margin, 2)
					}
					priority := 1
					testNativeSharedLogInbox(t, db, service, reader)
					assert.ErrorIs(t, service.UpdateChannelControl(context.Background(), ChannelControlChange{ID: 10, Priority: &priority}), ErrNativeWriteNotReady)
					_, err = service.BindChannel(context.Background(), 10, "local", storage.Channel{ID: 7}, connector.APIKey{ID: 9}, "synthetic-unused")
					assert.ErrorIs(t, err, ErrNativeWriteNotReady)
					assert.Error(t, service.Delete())
					reader.controls = true
					_, err = service.AttachNative(context.Background(), reader)
					require.NoError(t, err)
					require.False(t, service.nativeControls, "older hosts retain reads but cannot enable native writes")
					reader.configurationVersions = true
					_, err = service.AttachNative(context.Background(), reader)
					require.NoError(t, err)
					_, err = service.ReadControlState(context.Background())
					require.Error(t, err, "missing advertised configuration version cannot be used as a strategy baseline")
					reader.configurationVersion = strings.Repeat("a", 64)
					state, err := service.ReadControlState(context.Background())
					require.NoError(t, err)
					serialized, err := json.Marshal(state)
					require.NoError(t, err)
					require.NotContains(t, string(serialized), reader.configurationVersion, "internal configuration versions are omitted from browser DTOs")
					reader.configurationVersion = strings.Repeat("b", 64)
					updated, err := service.ReadControlState(context.Background())
					require.NoError(t, err)
					require.NotEqual(t, state.Hash, updated.Hash)
					reader.failure = errors.New("host unavailable")
					_, err = service.ListChannels(context.Background())
					assert.Error(t, err, "do not use old token as fallback")
					// Restart adoption preserves the exact same row and binding identity.
					reader.failure = nil
					restarted := NewService(repo, cipher)
					attached, err = restarted.AttachNative(context.Background(), reader)
					require.NoError(t, err)
					assert.True(t, attached)
					again, err := repo.Get()
					require.NoError(t, err)
					assert.Equal(t, current.ID, again.ID)
					if mode == "fresh" {
						// Turning native mode off permits explicit remote configuration,
						// but must remove the local marker before a later native restart.
						legacy := NewService(repo, cipher)
						remote, err := legacy.Save(SaveInput{Name: "explicit remote", SiteURL: "https://foreign.example.com", UserID: "1", AccessToken: "synthetic-remote-token", Enabled: true})
						require.NoError(t, err)
						assert.Equal(t, "newapi", remote.Type)
						resumed := NewService(repo, cipher)
						attached, err := resumed.AttachNative(context.Background(), reader)
						require.NoError(t, err)
						assert.False(t, attached, "a reconfigured remote must never be treated as the current gateway")
					}
				})
			}
		})
	}
}

func testNativeSharedLogInbox(t *testing.T, db *gorm.DB, service *Service, reader *nativeReaderFixture) {
	tables := []any{&storage.NativeLogInbox{}, &storage.NativeLogFeedState{}}
	require.NoError(t, db.Migrator().DropTable(tables...))
	for _, table := range tables {
		require.False(t, db.Migrator().HasTable(table))
		if db.Dialector.Name() != "sqlite" {
			t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(table)) })
		}
	}
	require.NoError(t, db.AutoMigrate(tables...))
	require.NoError(t, db.AutoMigrate(tables...))
	require.True(t, db.Migrator().HasIndex(&storage.NativeLogInbox{}, "idx_native_log_identity"))
	repo := storage.NewNativeLogs(db)
	service.nativeLogsRepo = repo
	now := time.Now().Unix()
	start := now - 60
	page := &nativedata.LogEvents{SourceID: "fixture-log-source", StartedAt: start, RetainedFrom: start, ObservedAt: now, Items: []nativedata.LogEvent{{ID: 3, Log: nativedata.Log{ID: 3, Type: 2, CreatedAt: now - 1, ChannelID: 10, UserID: 2, Quota: 71, HealthOutcome: "ignored"}}, {ID: 2, Log: nativedata.Log{ID: 2, Type: 5, CreatedAt: now - 1, ChannelID: 10, StatusCode: 500, HealthOutcome: "failure"}}}}
	evidence := &nativedata.RelayKeyIdentity{ChannelID: 10, Epoch: "test-epoch", Fingerprint: "test-fingerprint", CredentialVersion: "v1", SelectedAt: time.Unix(now-1, 0).UTC()}
	page.Items[0].Log.RelayKeyIdentity = evidence
	ctx := context.Background()
	sink := &nativeAckFixture{}
	assert.Error(t, service.consumeNativeLogEvents(ctx, sink, repo, page, func(context.Context, []HealthLog) error { return assert.AnError }))
	assert.Zero(t, sink.acks, "failed health persistence must not acknowledge host events")
	require.NoError(t, service.consumeNativeLogEvents(ctx, sink, repo, page, func(context.Context, []HealthLog) error { return nil }))
	assert.Equal(t, 1, sink.acks)
	ready, _, handled, err := repo.Read(ctx, service.nativeID, start, now, []int{2, 5})
	require.NoError(t, err)
	assert.True(t, handled)
	assert.Len(t, ready, 2, "continuous nonempty batches need not wait for an idle feed")
	var count int64
	require.NoError(t, db.Model(&storage.NativeLogInbox{}).Count(&count).Error)
	assert.EqualValues(t, 2, count)
	page.Items = nil
	require.NoError(t, repo.Save(ctx, service.nativeID, page))
	before := len(reader.queries)
	health, complete, err := service.HealthLogsPartial(ctx, time.Unix(start, 0), time.Unix(now, 0))
	require.NoError(t, err)
	assert.True(t, complete)
	require.Len(t, health, 2)
	assert.Equal(t, "failure", health[0].HealthOutcome)
	margin, err := service.MarginLogs(ctx, time.Unix(start, 0), time.Unix(now, 0))
	require.NoError(t, err)
	item, err := service.Get()
	require.NoError(t, err)
	if item.ExcludeMargin {
		assert.Empty(t, margin)
	} else {
		require.Len(t, margin, 1)
		assert.EqualValues(t, 71, margin[0].Quota, "health exclusion does not erase settled billing")
	}
	assert.Len(t, reader.queries, before, "health and margin share the persisted feed without host log polling")
	// An inbox can be reopened without fetching the same host logs again.
	restarted := storage.NewNativeLogs(db)
	rows, _, handled, err := restarted.Read(ctx, service.nativeID, start, now, []int{2, 5})
	require.NoError(t, err)
	assert.True(t, handled)
	assert.Len(t, rows, 2)
	_, _, handled, err = restarted.Read(ctx, service.nativeID, start-1, now, []int{2})
	require.NoError(t, err)
	assert.False(t, handled, "history predating capture uses the established bounded source")
	// The acknowledged host outbox no longer contains key evidence. Both
	// historical and gap repair reads must recover it from the worker inbox.
	reader.logRows = []nativedata.Log{{ID: 3, Type: 2, CreatedAt: now - 1, ChannelID: 10, Quota: 99, HealthOutcome: "success"}, {ID: 4, Type: 2, CreatedAt: now - 1, ChannelID: 10}}
	for _, gap := range []int64{0, 1} {
		page.GapCount = gap
		require.NoError(t, repo.Save(ctx, service.nativeID, page))
		from := start
		if gap == 0 {
			from--
		}
		fallback, complete, err := service.nativeLogs(ctx, time.Unix(from, 0), time.Unix(now, 0), []int{2})
		require.NoError(t, err)
		require.True(t, complete)
		require.Len(t, fallback, 2)
		require.Equal(t, evidence, fallback[0].RelayKeyIdentity)
		require.EqualValues(t, 99, fallback[0].Quota)
		require.Equal(t, "success", fallback[0].HealthOutcome)
		require.Nil(t, fallback[1].RelayKeyIdentity, "missing evidence must not be inferred")
		reader.logRows[0].RelayKeyIdentity = nil
	}
	for _, mutate := range []func(*nativedata.Log){
		func(log *nativedata.Log) { log.ChannelID++ },
		func(log *nativedata.Log) { log.CreatedAt++ },
		func(log *nativedata.Log) { log.RequestID = "other-request" },
		func(log *nativedata.Log) { log.Type = 5 },
	} {
		copy := []nativedata.Log{reader.logRows[0]}
		mutate(&copy[0])
		require.NoError(t, repo.AttachRequestEvidence(ctx, service.nativeID, copy))
		require.Nil(t, copy[0].RelayKeyIdentity)
	}
	// Same ID from another host must never be used as evidence.
	require.NoError(t, db.Model(&storage.NativeLogFeedState{}).Where("id = ?", service.nativeID).Update("source_id", "other-host").Error)
	require.NoError(t, repo.AttachRequestEvidence(ctx, service.nativeID, reader.logRows))
	require.Nil(t, reader.logRows[0].RelayKeyIdentity)
	require.NoError(t, db.Model(&storage.NativeLogFeedState{}).Where("id = ?", service.nativeID).Update("source_id", page.SourceID).Error)
	reader.logRows = nil
	page.GapCount = 0
	page.SourceID = "replacement-source"
	assert.Error(t, repo.Save(ctx, service.nativeID, page))
	repo.Block(ctx, service.nativeID)
	_, _, err = service.HealthLogsPartial(ctx, time.Unix(start, 0), time.Unix(now, 0))
	assert.Error(t, err, "source replacement does not silently reuse old log IDs")
	page.SourceID = "fixture-log-source"
	require.NoError(t, repo.Save(ctx, service.nativeID, page))
	service.nativeLogsRepo = nil
}

type nativeAckFixture struct{ acks int }

func (*nativeAckFixture) CanAckLogEvents() bool { return true }
func (*nativeAckFixture) LogEvents(context.Context) (*nativedata.LogEvents, error) {
	return nil, assert.AnError
}
func (f *nativeAckFixture) AckLogEvents(context.Context, string, []int64) error { f.acks++; return nil }

// Test the actual native Unix HTTP client, including background dispatch. The
// Windows host cross-compiles this test; the packaged Linux runtime executes it.
func TestNativePricingAutomationUnixTransport(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Unix transport runs in the Linux runtime")
	}
	ctx := context.Background()
	socketDirectory, err := os.MkdirTemp("", "ops-unix-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(socketDirectory)) })
	socket := filepath.Join(socketDirectory, "pricing.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	capability := base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("a", 32)))
	background := base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("b", 32)))
	type received struct {
		Method, Path, Capability, Grant string
		Body                            []byte
	}
	requests := make(chan received, 8)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		requests <- received{r.Method, r.URL.Path, r.Header.Get("Authorization"), r.Header.Get(nativedata.ControlHeader), body}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == nativedata.Prefix+"control/relay-key" {
			var envelope map[string]string
			assert.NoError(t, json.Unmarshal(body, &envelope))
			var command nativedata.RelayKeyCommand
			assert.NoError(t, json.Unmarshal([]byte(envelope["command_body"]), &command))
			result, _ := json.Marshal(nativedata.RelayKeyResult{CommandID: command.CommandID, Committed: true, Verified: true, CacheSynced: true})
			_, _ = w.Write(result)
		} else if r.Method == http.MethodPost {
			_, _ = w.Write([]byte(`{"command_id":"strategy-synthetic-price","committed":true,"cache_synced":true,"verified":true}`))
		} else {
			_, _ = w.Write([]byte(`{"enabled":true,"policy_id":1,"policy_version":3,"policy_hash":"approved","actor":"newapi-auto-pricing:1:7"}`))
		}
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client, err := nativedata.New(nativedata.Bootstrap{Version: 1, Socket: socket, Capability: capability, AutomationCapability: background})
	require.NoError(t, err)
	defer client.Close()
	status, err := client.PricingAutomationStatus(ctx)
	require.NoError(t, err)
	require.True(t, status.Enabled)
	read := <-requests
	require.Equal(t, "GET", read.Method)
	require.Equal(t, nativedata.Prefix+"pricing-automation", read.Path)
	require.Equal(t, "Bearer "+capability, read.Capability)
	approval := []byte(`{"enabled":true,"policy_id":1,"policy_version":3,"policy_hash":"approved","limits":{"default":{"max_raise_pct":0.05,"max_lower_pct":0}}}`)
	_, err = client.ConfigurePricingAutomation(ctx, approval)
	require.Error(t, err)
	_, err = client.ConfigurePricingAutomation(nativedata.WithControlGrant(ctx, strings.Repeat("c", 43)), approval)
	require.NoError(t, err)
	approved := <-requests
	require.Equal(t, "PATCH", approved.Method)
	require.Equal(t, nativedata.Prefix+"pricing-automation", approved.Path)
	require.Equal(t, approval, approved.Body)
	require.Equal(t, "Bearer "+capability, approved.Capability)
	require.Len(t, approved.Grant, 43)
	command := []byte(`{"command_id":"strategy-synthetic-price","channels":[],"group_ratios":{"expected_version":"current","values":{"default":1.05}}}`)
	policy := nativedata.AutomationPolicy{Enabled: true, PolicyID: 1, PolicyVersion: 3, PolicyHash: "approved"}
	_, err = client.ApplyStrategyPricingControls(nativedata.WithAutomation(ctx, policy, "newapi-auto:1", false), command)
	require.Error(t, err)
	for _, recovery := range []bool{false, true} {
		result, err := client.ApplyStrategyPricingControls(nativedata.WithPricingAutomation(ctx, policy, "newapi-auto-pricing:1:7", recovery), command)
		require.NoError(t, err)
		require.True(t, result.Committed)
		applied := <-requests
		require.Equal(t, "POST", applied.Method)
		require.Equal(t, nativedata.Prefix+"pricing-automation/control", applied.Path)
		require.Equal(t, "Bearer "+background, applied.Capability)
		require.Empty(t, applied.Grant)
		var envelope struct {
			PolicyID      uint   `json:"policy_id"`
			PolicyVersion int    `json:"policy_version"`
			PolicyHash    string `json:"policy_hash"`
			Actor         string `json:"actor"`
			Body          string `json:"body"`
			Recovery      bool   `json:"recovery"`
		}
		require.NoError(t, json.Unmarshal(applied.Body, &envelope))
		require.Equal(t, string(command), envelope.Body)
		require.Equal(t, "newapi-auto-pricing:1:7", envelope.Actor)
		require.Equal(t, recovery, envelope.Recovery)
		require.Equal(t, "approved", envelope.PolicyHash)
	}
	require.Empty(t, requests, "rejected local calls must not fall back to manual or route endpoints")
	relayBody := []byte(" {\n\"command_id\":\"00000000-0000-4000-8000-000000000001\"} \n")
	_, err = client.ApplyRelayKey(ctx, relayBody, "synthetic-relay-key", "synthetic-material")
	require.Error(t, err)
	_, err = client.ApplyRelayKey(nativedata.WithPricingAutomation(ctx, policy, "newapi-auto-pricing:1:7", false), relayBody, "synthetic-relay-key", "synthetic-material")
	require.Error(t, err, "automation capability grants no relay credential writes")
	for _, recovery := range []bool{false, true} {
		key, material := "synthetic-relay-key", "synthetic-material"
		if recovery {
			key, material = "", ""
		}
		result, err := client.ApplyRelayKey(nativedata.WithControlGrant(ctx, strings.Repeat("c", 43)), relayBody, key, material)
		require.NoError(t, err)
		require.True(t, result.Committed)
		received := <-requests
		require.Equal(t, "PATCH", received.Method)
		require.Equal(t, nativedata.Prefix+"control/relay-key", received.Path)
		require.Equal(t, "Bearer "+capability, received.Capability)
		require.Len(t, received.Grant, 43)
		var envelope map[string]string
		require.NoError(t, json.Unmarshal(received.Body, &envelope))
		require.Equal(t, string(relayBody), envelope["command_body"], "exact approved bytes survive the secret envelope")
		require.Equal(t, key, envelope["key"])
		require.Equal(t, material, envelope["material"])
	}
	require.Empty(t, requests)
}
