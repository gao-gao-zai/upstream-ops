package notify

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Empty legacy subscriptions mean all upstream events, never group alerts.
// Receiving every downstream group requires an explicit all=true.
type GroupSubscription struct {
	Enabled bool     `json:"enabled"`
	Only    bool     `json:"only"`
	All     bool     `json:"all"`
	Groups  []string `json:"groups,omitempty"`
}

func NormalizeGroupAlerts(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	var sub GroupSubscription
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if len(raw) > 16384 || !json.Valid([]byte(raw)) || dec.Decode(&sub) != nil {
		return "", errors.New("下游分组通知配置无效")
	}
	if !sub.Enabled {
		return "", nil
	}
	if sub.All == (len(sub.Groups) > 0) || len(sub.Groups) > 128 {
		return "", errors.New("请明确选择全部下游分组，或指定 1 至 128 个分组")
	}
	for i, name := range sub.Groups {
		name = strings.TrimSpace(name)
		if name == "" || utf8.RuneCountInString(name) > 256 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return "", errors.New("下游分组名称无效")
		}
		sub.Groups[i] = name
	}
	slices.Sort(sub.Groups)
	sub.Groups = slices.Compact(sub.Groups)
	value, err := json.Marshal(sub)
	return string(value), err
}

func groupSubscription(raw string) GroupSubscription {
	var sub GroupSubscription
	if raw != "" && json.Unmarshal([]byte(raw), &sub) == nil && sub.Enabled {
		return sub
	}
	return GroupSubscription{}
}

func (s GroupSubscription) matches(group string) bool {
	return s.Enabled && (s.All || slices.Contains(s.Groups, group))
}
