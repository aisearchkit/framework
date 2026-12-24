package httpx

import (
	"fmt"
	"sort"
	"strings"
)

type routeEdge struct {
	path string
	node *routeNode
}
type routeNode struct {
	static    map[string]*routeNode // registration-time lookup
	edges     []routeEdge           // immutable, sorted lookup table on the request path
	param     *routeNode
	paramName string
	wildcard  bool
	handler   Handler
}
type router struct{ methods map[string]*routeNode }

type routeParam struct {
	name  string
	value []byte
}

// routeParams keeps the common small parameter set inline. Values borrow the
// request path for the lifetime of the handler; Context.Param materializes a
// string only when the application actually reads a parameter.
type routeParams struct {
	inline [4]routeParam
	extra  []routeParam
	count  int
}

func (p *routeParams) add(name string, value []byte) {
	param := routeParam{name: name, value: value}
	if p.count < len(p.inline) {
		p.inline[p.count] = param
	} else {
		p.extra = append(p.extra, param)
	}
	p.count++
}

func (p *routeParams) truncate(count int) {
	if count < len(p.inline) {
		for i := count; i < p.count && i < len(p.inline); i++ {
			p.inline[i] = routeParam{}
		}
	}
	if count < len(p.inline) {
		p.extra = p.extra[:0]
	} else if count-len(p.inline) < len(p.extra) {
		p.extra = p.extra[:count-len(p.inline)]
	}
	p.count = count
}

func (p *routeParams) get(name string) string {
	for i := 0; i < p.count; i++ {
		var param routeParam
		if i < len(p.inline) {
			param = p.inline[i]
		} else {
			param = p.extra[i-len(p.inline)]
		}
		if param.name == name {
			return string(param.value)
		}
	}
	return ""
}

func newRouter() *router { return &router{methods: make(map[string]*routeNode)} }

func (r *router) add(method, pattern string, h Handler) error {
	if h == nil {
		return fmt.Errorf("httpx: nil handler")
	}
	if pattern == "" || pattern[0] != '/' {
		return fmt.Errorf("httpx: route %q must start with /", pattern)
	}
	parts := splitPath(pattern)
	root := r.methods[method]
	if root == nil {
		root = &routeNode{static: make(map[string]*routeNode)}
		r.methods[method] = root
	}
	n := root
	for i, part := range parts {
		if strings.HasPrefix(part, ":") || strings.HasPrefix(part, "*") {
			wildcard := strings.HasPrefix(part, "*")
			if len(part) < 2 {
				return fmt.Errorf("httpx: invalid parameter in %q", pattern)
			}
			if wildcard && i != len(parts)-1 {
				return fmt.Errorf("httpx: wildcard must be final in %q", pattern)
			}
			if n.param == nil {
				n.param = &routeNode{static: make(map[string]*routeNode), paramName: part[1:], wildcard: wildcard}
			}
			if n.paramName != "" && (n.paramName != part[1:] || n.wildcard != wildcard) {
				return fmt.Errorf("httpx: conflicting parameter names in %q", pattern)
			}
			n.paramName = part[1:]
			n = n.param
		} else {
			if n.static == nil {
				n.static = make(map[string]*routeNode)
			}
			child := n.static[part]
			if child == nil {
				child = &routeNode{static: make(map[string]*routeNode)}
				n.static[part] = child
				at := sort.Search(len(n.edges), func(i int) bool { return n.edges[i].path >= part })
				n.edges = append(n.edges, routeEdge{})
				copy(n.edges[at+1:], n.edges[at:])
				n.edges[at] = routeEdge{path: part, node: child}
			}
			n = child
		}
	}
	if n.handler != nil {
		return fmt.Errorf("httpx: route already registered: %s %s", method, pattern)
	}
	n.handler = h
	return nil
}

// match accepts the fasthttp-owned path bytes and avoids allocating a split path for static routes.
func (r *router) match(method string, path []byte) (Handler, routeParams) {
	root := r.methods[method]
	if root == nil {
		return nil, routeParams{}
	}
	start := 0
	for start < len(path) && path[start] == '/' {
		start++
	}
	end := len(path)
	for end > start && path[end-1] == '/' {
		end--
	}
	var params routeParams
	handler := matchNode(root, path, start, end, &params)
	if handler == nil {
		params.truncate(0)
	}
	return handler, params
}

func matchNode(n *routeNode, path []byte, start, end int, params *routeParams) Handler {
	if start >= end {
		return n.handler
	}
	segmentEnd := start
	for segmentEnd < end && path[segmentEnd] != '/' {
		segmentEnd++
	}
	segment := path[start:segmentEnd]
	at := sort.Search(len(n.edges), func(i int) bool { return compareSegment(segment, n.edges[i].path) <= 0 })
	if at < len(n.edges) && compareSegment(segment, n.edges[at].path) == 0 {
		if handler := matchNode(n.edges[at].node, path, segmentEnd+1, end, params); handler != nil {
			return handler
		}
	}
	if n.param == nil {
		return nil
	}
	previous := params.count
	if n.param.wildcard {
		params.add(n.paramName, path[start:end])
		if handler := n.param.handler; handler != nil {
			return handler
		}
		params.truncate(previous)
		return nil
	}
	params.add(n.paramName, segment)
	if handler := matchNode(n.param, path, segmentEnd+1, end, params); handler != nil {
		return handler
	}
	params.truncate(previous)
	return nil
}

func compareSegment(segment []byte, key string) int {
	limit := len(segment)
	if len(key) < limit {
		limit = len(key)
	}
	for i := 0; i < limit; i++ {
		if segment[i] < key[i] {
			return -1
		}
		if segment[i] > key[i] {
			return 1
		}
	}
	if len(segment) < len(key) {
		return -1
	}
	if len(segment) > len(key) {
		return 1
	}
	return 0
}
func splitPath(path string) []string {
	if path == "" || path == "/" {
		return nil
	}
	path = strings.Trim(path, "/")
	if path == "" {
		return nil
	}
	return strings.Split(path, "/")
}
