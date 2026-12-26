package health

import (
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestDemandProbeRequiresMoreThanAuditableCostEvidence(t *testing.T) {
	now := time.Now()
	target := storage.HealthTarget{
		ID: 11, DownstreamID: 1, DownstreamChannelID: 11, Enabled: true, RemoteStatus: 1,
		UpstreamChannelID: 7, UpstreamKeyID: 11, UpstreamGroup: "provider",
	}
	channel := demandChannel(11, 7, now)
	association := &channel.NativeCostAssociations[0]
	association.Epoch = strings.Repeat("a", 64)
	association.Fingerprint = strings.Repeat("b", 64)
	association.SourceVersion = strings.Repeat("c", 64)
	association.CredentialVersion = strings.Repeat("d", 64)
	require.NotEmpty(t, demandRoute(target, channel, "group", "model", now))

	// Even a stale projection that still carries a manual binding or a
	// matched status must not turn an auditable receipt into probe authority.
	association.Reason = nativedata.CostOnly
	require.NotEmpty(t, association.AuditBasis())
	require.Empty(t, demandRoute(target, channel, "group", "model", now))
	channel.NativeAssociationStatus = nativedata.CostOnly
	require.Empty(t, demandRoute(target, channel, "group", "model", now))
	channel.NativeBinding, channel.NativeAssociationStatus = true, "matched"
	channel.NativeAssociations = channel.NativeCostAssociations
	require.Empty(t, demandRoute(target, channel, "group", "model", now))
}
