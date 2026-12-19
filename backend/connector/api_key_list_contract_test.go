package connector_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/connector/newapi"
	"github.com/bejix/upstream-ops/backend/connector/sub2api"
)

func TestListAPIKeysContract(t *testing.T) {
	for _, provider := range []struct {
		name                      string
		client                    connector.Connector
		envelope, rejected        string
		list, search              string
		items, groupsPath, groups string
	}{
		{
			name: "newapi", client: newapi.New(),
			envelope:   `{"success":true,"data":%s}`,
			rejected:   `{"success":false,"message":"denied"}`,
			list:       "/api/token/?p=1&page_size=20",
			search:     "/api/token/search?keyword=a%2Bb&p=3&page_size=100&token=a%2Bb",
			items:      `[{"id":7,"group":"pro"},{"id":2,"group":"auto"}]`,
			groupsPath: "/api/user/self/groups",
			groups:     `{"pro":{"ratio":1.5,"desc":"mapped"},"auto":{"ratio":"auto","desc":"skip"}}`,
		},
		{
			name: "sub2api", client: sub2api.New(),
			envelope:   `{"code":0,"data":%s}`,
			rejected:   `{"code":1,"message":"denied"}`,
			list:       "/api/v1/keys?page=1&page_size=20&sort_by=created_at&sort_order=desc",
			search:     "/api/v1/keys?group_id=4&page=3&page_size=100&search=a%2Bb&sort_by=created_at&sort_order=desc&status=active",
			items:      `[{"id":7,"group_id":4,"group":{"id":9,"name":"inline","description":"original","rate_multiplier":2}},{"id":2}]`,
			groupsPath: "/api/v1/groups/available",
			groups:     `[{"id":4,"name":"pro","description":"mapped","rate_multiplier":1.25}]`,
		},
	} {
		t.Run(provider.name, func(t *testing.T) {
			type reply struct{ path, body string }
			ok := func(data string) string { return fmt.Sprintf(provider.envelope, data) }
			list := func(t *testing.T, q connector.APIKeyQuery, replies ...reply) (*connector.APIKeyPage, error) {
				t.Helper()
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					i := int(calls.Add(1)) - 1
					path := r.URL.Path
					if query := r.URL.Query().Encode(); query != "" {
						path += "?" + query
					}
					if i >= len(replies) || r.Method != http.MethodGet || path != replies[i].path {
						t.Errorf("unexpected request %d: %s %s", i+1, r.Method, path)
						http.Error(w, "unexpected request", http.StatusBadRequest)
						return
					}
					_, _ = w.Write([]byte(replies[i].body))
				}))
				defer srv.Close()
				page, err := provider.client.ListAPIKeys(context.Background(), &connector.Channel{SiteURL: srv.URL + "/"}, &connector.AuthSession{}, q)
				if n := int(calls.Load()); n != len(replies) {
					t.Errorf("requests = %d, want %d", n, len(replies))
				}
				return page, err
			}

			t.Run("empty_defaults", func(t *testing.T) {
				page, err := list(t, connector.APIKeyQuery{Page: -1, PageSize: -2, Search: "  "},
					reply{provider.list, ok(`{"items":null,"page":-2,"page_size":-1,"pages":-1}`)},
					reply{provider.groupsPath, provider.rejected})
				if err != nil || page == nil || page.Items == nil || len(page.Items) != 0 || page.Page != 1 || page.PageSize != 20 || page.Pages != 1 {
					t.Fatalf("empty page = %+v, err = %v", page, err)
				}
			})

			t.Run("search_and_groups", func(t *testing.T) {
				replies := []reply{
					{provider.search, ok(`{"items":` + provider.items + `,"total":201}`)},
					{provider.groupsPath, ok(provider.groups)},
				}
				if provider.name == "sub2api" {
					replies = append(replies, reply{"/api/v1/groups/rates", ok(`{"4":1.5}`)})
				}
				query := connector.APIKeyQuery{Page: 3, PageSize: 101, Search: " a+b ", Status: " active ", GroupID: " 4 "}
				page, err := list(t, query, replies...)
				if err != nil || page == nil || len(page.Items) != 2 || page.Page != 3 || page.PageSize != 100 || page.Total != 201 || page.Pages != 3 {
					t.Fatalf("search page = %+v, err = %v", page, err)
				}
				a, b := page.Items[0], page.Items[1]
				if a.ID != 7 || a.GroupName != "pro" || a.GroupDescription != "mapped" || a.GroupRatio != 1.5 || b.ID != 2 || b.GroupName != "" || b.GroupRatio != 0 {
					t.Fatalf("mapped keys = %+v", page.Items)
				}
			})

			t.Run("group_failure_preserves_keys", func(t *testing.T) {
				page, err := list(t, connector.APIKeyQuery{},
					reply{provider.list, ok(`{"items":` + provider.items + `,"page":2,"page_size":5,"total":20}`)},
					reply{provider.groupsPath, provider.rejected})
				if err != nil || page == nil || len(page.Items) != 2 || page.Page != 2 || page.PageSize != 5 || page.Pages != 4 {
					t.Fatalf("fallback page = %+v, err = %v", page, err)
				}
				key := page.Items[0]
				if provider.name == "newapi" {
					if key.Group != "pro" || key.GroupName != "" || key.GroupRatio != 0 {
						t.Fatalf("unresolved group = %+v", key)
					}
				} else if key.GroupID == nil || *key.GroupID != 4 || key.GroupName != "inline" || key.GroupDescription != "original" || key.GroupRatio != 2 {
					t.Fatalf("inline group = %+v", key)
				}
			})

			if provider.name == "sub2api" {
				t.Run("rate_failure_keeps_group_multiplier", func(t *testing.T) {
					page, err := list(t, connector.APIKeyQuery{},
						reply{provider.list, ok(`{"items":[{"id":7,"group":{"id":4}}]}`)},
						reply{provider.groupsPath, ok(provider.groups)},
						reply{"/api/v1/groups/rates", provider.rejected})
					if err != nil || page == nil || len(page.Items) != 1 || page.Items[0].GroupName != "pro" || page.Items[0].GroupRatio != 1.25 {
						t.Fatalf("group multiplier fallback = %+v, err = %v", page, err)
					}
				})
			}

			t.Run("explicit_pages", func(t *testing.T) {
				page, err := list(t, connector.APIKeyQuery{},
					reply{provider.list, ok(`{"items":[],"total":1,"pages":9}`)},
					reply{provider.groupsPath, provider.rejected})
				if err != nil || page == nil || page.Pages != 9 {
					t.Fatalf("explicit pages = %+v, err = %v", page, err)
				}
			})

			t.Run("list_errors_skip_groups", func(t *testing.T) {
				for _, tc := range []struct{ body, prefix string }{
					{provider.rejected, " api keys: denied"},
					{ok(`{"items":{}}`), " api keys decode: "},
				} {
					page, err := list(t, connector.APIKeyQuery{}, reply{provider.list, tc.body})
					if page != nil || err == nil || !strings.HasPrefix(err.Error(), provider.name+tc.prefix) {
						t.Fatalf("page = %+v, err = %v, want %s%s", page, err, provider.name, tc.prefix)
					}
					if tc.body != provider.rejected {
						var mismatch *json.UnmarshalTypeError
						if !errors.As(err, &mismatch) || mismatch.Struct != "" || mismatch.Field != "items" {
							t.Fatalf("unexpected page decode error: %v", err)
						}
					}
				}
			})
		})
	}
}
