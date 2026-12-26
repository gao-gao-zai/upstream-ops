package api

import (
	"encoding/json"
	"testing"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestNativeCostOnlyStatusRespectsSupplierScope(t *testing.T) {
	ch := downstream.RemoteChannel{
		ID: 10, NativeAssociationStatus: nativedata.CostOnly,
		NativeCostAssociations: []storage.NativeKeyAssociation{{
			Reason: nativedata.CostOnly, Active: true, UpstreamChannelID: 7, UpstreamKeyName: "private-fixture",
		}},
	}
	p := &authz.Principal{NativeProvider: "newapi", NewAPIChannelIDs: []int{10}, ChannelIDs: []uint{10}}
	view := nativeVisibleDownstreamChannel(ch, p)
	require.Equal(t, "restricted", view.NativeAssociationStatus)
	require.Empty(t, view.NativeCostAssociations)
	p.ChannelIDs = []uint{7}
	view = nativeVisibleDownstreamChannel(ch, p)
	require.Equal(t, nativedata.CostOnly, view.NativeAssociationStatus)
	require.Empty(t, view.NativeCostAssociations)
	require.Nil(t, view.Binding)
	raw, err := json.Marshal(view)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "private-fixture")
	require.Len(t, ch.NativeCostAssociations, 1)
	ch.NativeAssociationStatus = "cost_candidate_conflict"
	require.Equal(t, "restricted", nativeVisibleDownstreamChannel(ch, p).NativeAssociationStatus)
}
