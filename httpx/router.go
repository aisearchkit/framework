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
func (r *router) match(method string, path []byte) (Handler, map[string]string) {
	root := r.methods[method]
	if root == nil {
		return nil, nil
	}
	start := 0
	for start < len(path) && path[start] == '/' {
		start++
	}
	end := len(path)
	for end > start && path[end-1] == '/' {
		end--
	}
	var params map[string]string
	handler := matchNode(root, path, start, end, &params)
	return handler, params
}

func matchNode(n *routeNode, path []byte, start, end int, params *map[string]string) Handler {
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
	if *params == nil {
		*params = make(map[string]string, 2)
	}
	if n.param.wildcard {
		(*params)[n.paramName] = string(path[start:end])
		if handler := n.param.handler; handler != nil {
			return handler
		}
		delete(*params, n.paramName)
		return nil
	}
	(*params)[n.paramName] = string(segment)
	if handler := matchNode(n.param, path, segmentEnd+1, end, params); handler != nil {
		return handler
	}
	delete(*params, n.paramName)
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
