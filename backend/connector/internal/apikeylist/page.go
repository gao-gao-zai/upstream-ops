// Package apikeylist handles the pagination shared by the API key connectors.
package apikeylist

import (
	"math"
	"strings"

	"github.com/bejix/upstream-ops/backend/connector"
)

func NormalizeQuery(q connector.APIKeyQuery) connector.APIKeyQuery {
	q.Page = max(1, q.Page)
	if q.PageSize < 1 {
		q.PageSize = 20
	}
	q.PageSize = min(100, q.PageSize)
	q.Search = strings.TrimSpace(q.Search)
	return q
}

// Page holds the unwrapped response with the provider's original key fields.
// Keep this anonymous so decode errors retain their original field paths.
type Page[T any] = struct {
	Items    []T   `json:"items"`
	Total    int64 `json:"total"`
	Page     int   `json:"page"`
	PageSize int   `json:"page_size"`
	Pages    int   `json:"pages"`
}

// Result fills missing metadata from the normalized request. The upstream may
// have used a different page size, so use its value to infer missing page counts.
func Result[T any](p Page[T], query connector.APIKeyQuery, convert func(T) connector.APIKey) *connector.APIKeyPage {
	if p.Page <= 0 {
		p.Page = query.Page
	}
	if p.PageSize <= 0 {
		p.PageSize = query.PageSize
	}
	if p.Pages <= 0 {
		p.Pages = max(1, int(math.Ceil(float64(p.Total)/float64(p.PageSize))))
	}
	items := make([]connector.APIKey, len(p.Items))
	for i, item := range p.Items {
		items[i] = convert(item)
	}
	return &connector.APIKeyPage{Items: items, Total: p.Total, Page: p.Page, PageSize: p.PageSize, Pages: p.Pages}
}

func SetGroup(key *connector.APIKey, group connector.APIKeyGroup) {
	key.GroupName = group.Name
	key.GroupDescription = group.Description
	key.GroupRatio = group.Ratio
}
