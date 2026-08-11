package connector

import "testing"

func TestMergeCookieHeaders(t *testing.T) {
	got := MergeCookieHeaders("cf_clearance=old; theme=dark", "session=ok; cf_clearance=new")
	want := "cf_clearance=new; theme=dark; session=ok"
	if got != want {
		t.Fatalf("MergeCookieHeaders = %q, want %q", got, want)
	}
}
