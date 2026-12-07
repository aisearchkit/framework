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
	if h == nil || params["path"] != "css/site.css" {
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
	if got == nil || params["id"] != "fixed" {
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
