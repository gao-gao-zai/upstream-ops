package externalapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type downstreamView struct {
	ID            uint       `json:"id"`
	Name          string     `json:"name"`
	Type          string     `json:"type"`
	Enabled       bool       `json:"enabled"`
	RemoteVersion string     `json:"remote_version,omitempty"`
	RemoteRole    int        `json:"remote_role,omitempty"`
	LastTestAt    *time.Time `json:"last_test_at,omitempty"`
	LastError     string     `json:"last_error,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

func makeDownstreamView(item *storage.Downstream) downstreamView {
	return downstreamView{
		ID:            item.ID,
		Name:          item.Name,
		Type:          item.Type,
		Enabled:       item.Enabled,
		RemoteVersion: item.RemoteVersion,
		RemoteRole:    item.RemoteRole,
		LastTestAt:    item.LastTestAt,
		LastError:     item.LastError,
		CreatedAt:     item.CreatedAt,
		UpdatedAt:     item.UpdatedAt,
	}
}

type downstreamChannelView struct {
	ID                    int64                         `json:"id"`
	Name                  string                        `json:"name"`
	Type                  int                           `json:"type"`
	Status                int                           `json:"status"`
	Models                string                        `json:"models"`
	Priority              int                           `json:"priority"`
	Weight                int                           `json:"weight"`
	Group                 string                        `json:"group,omitempty"`
	Groups                []string                      `json:"groups,omitempty"`
	DownstreamGroupRatios map[string]float64            `json:"downstream_group_ratios,omitempty"`
	Balance               float64                       `json:"balance"`
	Binding               *storage.DownstreamKeyBinding `json:"binding,omitempty"`
}

func makeDownstreamChannelView(item downstream.RemoteChannel) downstreamChannelView {
	return downstreamChannelView{
		ID:                    item.ID,
		Name:                  item.Name,
		Type:                  item.Type,
		Status:                item.Status,
		Models:                item.Models,
		Priority:              item.Priority,
		Weight:                item.Weight,
		Group:                 item.Group,
		Groups:                item.Groups,
		DownstreamGroupRatios: item.DownstreamGroupRatios,
		Balance:               item.Balance,
		Binding:               item.Binding,
	}
}

func (s *Server) serveDownstream(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeDownstreamRead); !ok {
		return
	}
	if s.downstreamReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	item, err := s.downstreamReader.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		writeJSON(w, http.StatusOK, map[string]any{"data": nil})
		return
	}
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": makeDownstreamView(item)})
}

func (s *Server) serveDownstreamChannels(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeDownstreamRead); !ok {
		return
	}
	if s.downstreamReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	items, err := s.downstreamReader.ListChannels(request.Context())
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, err)
		return
	}
	out := make([]downstreamChannelView, 0, len(items))
	for _, item := range items {
		out = append(out, makeDownstreamChannelView(item))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (s *Server) serveRateGroups(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeRatesRead); !ok {
		return
	}
	if s.ratesReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	scope, err := storage.ParseRateScope(request.URL.Query().Get("scope"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	items, err := s.ratesReader.ListRateGroups(scope)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": items})
}

func (s *Server) serveRateChanges(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeRatesRead); !ok {
		return
	}
	if s.ratesReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	scope, err := storage.ParseRateScope(request.URL.Query().Get("scope"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	page, pageSize, err := parseExternalPage(request)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	channelID, err := parseExternalChannelID(request.URL.Query().Get("channel_id"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	items, total, err := s.ratesReader.ListChangeViewsPage(channelID, scope, page, pageSize)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	pages := 1
	if total > 0 {
		pages = int((total + int64(pageSize) - 1) / int64(pageSize))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": map[string]any{
		"items": items, "total": total, "page": page, "page_size": pageSize, "pages": pages,
	}})
}

func (s *Server) requireScope(w http.ResponseWriter, request *http.Request, scope string) (*AuthorizedClient, bool) {
	if s.auth == nil {
		http.Error(w, "external API unavailable", http.StatusServiceUnavailable)
		return nil, false
	}
	authorized, err := s.auth.Authenticate(request.Header.Get("Authorization"))
	if err != nil {
		w.Header().Set("WWW-Authenticate", "Bearer")
		if errors.Is(err, ErrUnauthorized) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		} else {
			http.Error(w, "external API unavailable", http.StatusServiceUnavailable)
		}
		return nil, false
	}
	if !contains(authorized.Permissions.Scopes, scope) {
		http.Error(w, "scope required", http.StatusForbidden)
		return nil, false
	}
	return authorized, true
}

func ensureGET(w http.ResponseWriter, request *http.Request) bool {
	if request.Method == http.MethodGet {
		return true
	}
	w.Header().Set("Allow", http.MethodGet)
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func parseExternalPage(request *http.Request) (int, int, error) {
	page, pageSize := 1, 20
	var err error
	if value := strings.TrimSpace(request.URL.Query().Get("page")); value != "" {
		page, err = strconv.Atoi(value)
		if err != nil || page < 1 {
			return 0, 0, errors.New("page 必须是正整数")
		}
	}
	if value := strings.TrimSpace(request.URL.Query().Get("page_size")); value != "" {
		pageSize, err = strconv.Atoi(value)
		if err != nil || pageSize < 1 || pageSize > 100 {
			return 0, 0, errors.New("page_size 必须在 1 到 100 之间")
		}
	}
	return page, pageSize, nil
}

func parseExternalChannelID(value string) (uint, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil || parsed == 0 || uint64(uint(parsed)) != parsed {
		return 0, errors.New("channel_id 必须是正整数")
	}
	return uint(parsed), nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeJSONError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
