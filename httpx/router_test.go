package httpx

import "testing"

func TestRouterRegistrationValidation(t *testing.T) {
	tests := []struct {
		name, method, path string
		handler            Handler
	}{
		{name: "nil handler", method: "GET", path: "/x"},
		{name: "relative path", method: "GET", path: "x", handler: func(*Context) error { return nil }},
		{name: "empty parameter", method: "GET", path: "/x/:", handler: func(*Context) error { return nil }},
		{name: "empty wildcard", method: "GET", path: "/x/*", handler: func(*Context) error { return nil }},
		{name: "non-final wildcard", method: "GET", path: "/x/*rest/end", handler: func(*Context) error { return nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := New()
			if err := app.Handle(tt.method, tt.path, tt.handler); err == nil {
				t.Fatal("expected registration error")
			}
		})
	}
}

func TestRouterWildcardAndTrailingSlash(t *testing.T) {
	r := newRouter()
	if err := r.add("GET", "/assets/*path", func(c *Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	h, params := r.match("GET", []byte("///assets/css/site.css///"))
	if h == nil || params.get("path") != "css/site.css" {
		t.Fatalf("handler=%v params=%v", h != nil, params)
	}
}

func TestRouterParameterBacktracksToStatic(t *testing.T) {
	r := newRouter()
	paramCalled, staticCalled := false, false
	param := func(*Context) error { paramCalled = true; return nil }
	static := func(*Context) error { staticCalled = true; return nil }
	if err := r.add("GET", "/items/:id/detail", param); err != nil {
		t.Fatal(err)
	}
	if err := r.add("GET", "/items/fixed/other", static); err != nil {
		t.Fatal(err)
	}
	got, params := r.match("GET", []byte("/items/fixed/detail"))
	if got == nil || params.get("id") != "fixed" {
		t.Fatalf("got wrong parameter fallback: handler=%v params=%v", got != nil, params)
	}
	if err := got(&Context{}); err != nil {
		t.Fatal(err)
	}
	if !paramCalled || staticCalled {
		t.Fatalf("paramCalled=%v staticCalled=%v", paramCalled, staticCalled)
	}
	got, _ = r.match("POST", []byte("/items/fixed/detail"))
	if got != nil {
		t.Fatal("matched an unregistered method")
	}
}

func TestRouterInlineParametersAndWildcard(t *testing.T) {
	r := newRouter()
	handler := func(*Context) error { return nil }
	if err := r.add("GET", "/orgs/:org/users/:user/files/:file/revisions/:revision", handler); err != nil {
		t.Fatal(err)
	}
	if err := r.add("GET", "/assets/*path", handler); err != nil {
		t.Fatal(err)
	}

	got, params := r.match("GET", []byte("/orgs/acme/users/alice/files/report/revisions/v2"))
	if got == nil {
		t.Fatal("expected multi-parameter route to match")
	}
	for name, want := range map[string]string{"org": "acme", "user": "alice", "file": "report", "revision": "v2"} {
		if value := params.get(name); value != want {
			t.Errorf("Param(%q)=%q, want %q", name, value, want)
		}
	}

	got, params = r.match("GET", []byte("/assets/css/site.css"))
	if got == nil || params.get("path") != "css/site.css" {
		t.Fatalf("wildcard route handler=%v path=%q", got != nil, params.get("path"))
	}
}

func TestRouterDoesNotAllocateForUnreadParameters(t *testing.T) {
	r := newRouter()
	if err := r.add("GET", "/users/:id", func(*Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	path := []byte("/users/42")
	allocs := testing.AllocsPerRun(1000, func() {
		_, params := r.match("GET", path)
		if params.count != 1 {
			panic("route parameter was not captured")
		}
	})
	if allocs != 0 {
		t.Fatalf("matching an unread parameter allocated %.2f objects per operation", allocs)
	}
}
