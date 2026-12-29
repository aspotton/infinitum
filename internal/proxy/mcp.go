package proxy

import (
	"context"
	"errors"
	"net/http"

	"github.com/aspotton/infinitum/internal/mcp"
	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

// MCPHandler is mounted only on the separate listener. Both protocols share
// the foreground gate, live corpus generation and configured embedding client.
func (s *Server) MCPHandler(endpoint *mcp.Endpoint) http.Handler {
	s.mcpStatus = endpoint.Status()
	return endpoint.Handler(s.version, s)
}

func (s *Server) MCPSearch(r *http.Request, query string, limit int) ([]recall.Hit, error) {
	t := s.begin(r)
	defer t.end()
	result, err := t.engine.Search(recall.Query{Input: recall.Input{Context: t.identity}, Query: query, Limit: limit, View: "current"})
	return result.Hits, err
}

func (s *Server) MCPGet(ctx context.Context, id string) (store.Memory, error) {
	if !s.cfg.Memory.Enabled {
		return store.Memory{}, errors.New("memory disabled")
	}
	return s.db.ActiveMemory(ctx, id)
}
