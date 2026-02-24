package api

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/apollo/dkv/internal/store"
)

// REST wires the gin router for the KV store.
type REST struct {
	kv *store.KVStore
}

// NewREST creates and configures the gin engine.
func NewREST(kv *store.KVStore) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), Logger(kv.NodeID()))

	h := &REST{kv: kv}

	r.PUT("/kv/:key", h.put)
	r.GET("/kv/:key", h.get)
	r.DELETE("/kv/:key", h.delete)
	r.POST("/kv/:key/cas", h.cas)
	r.GET("/kv", h.list)
	r.GET("/health", h.health)
	r.POST("/cluster/join", h.clusterJoin)

	return r
}

// PUT /kv/:key — body is raw bytes
func (h *REST) put(c *gin.Context) {
	key := c.Param("key")
	body, err := readBody(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if err := h.kv.Put(c.Request.Context(), key, body); err != nil {
		c.JSON(statusFromError(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// GET /kv/:key — query param ?strong=true for linearizable read
func (h *REST) get(c *gin.Context) {
	key := c.Param("key")

	var val []byte
	var found bool

	if c.Query("strong") == "true" {
		var err error
		val, found, err = h.kv.GetStrong(c.Request.Context(), key)
		if err != nil {
			c.JSON(statusFromError(err), gin.H{"error": err.Error()})
			return
		}
	} else {
		val, found = h.kv.GetEventual(key)
	}

	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": "key not found"})
		return
	}
	c.Data(http.StatusOK, "application/octet-stream", val)
}

// DELETE /kv/:key
func (h *REST) delete(c *gin.Context) {
	key := c.Param("key")
	if err := h.kv.Delete(c.Request.Context(), key); err != nil {
		c.JSON(statusFromError(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// POST /kv/:key/cas — body: {"expected": "<base64>", "value": "<base64>"}
func (h *REST) cas(c *gin.Context) {
	key := c.Param("key")
	var req struct {
		Expected []byte `json:"expected"`
		Value    []byte `json:"value"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if err := h.kv.CAS(c.Request.Context(), key, req.Expected, req.Value); err != nil {
		c.JSON(statusFromError(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// GET /kv?prefix=foo
func (h *REST) list(c *gin.Context) {
	prefix := c.Query("prefix")
	keys := h.kv.List(prefix)
	c.JSON(http.StatusOK, gin.H{"keys": keys})
}

// GET /health
func (h *REST) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"node_id":      h.kv.NodeID(),
		"raft_state":   h.kv.RaftState().String(),
		"raft_term":    h.kv.RaftTerm(),
		"commit_index": h.kv.CommitIndex(),
		"leader_addr":  h.kv.LeaderAddr(),
		"peers_count":  h.kv.PeersCount(),
	})
}

// POST /cluster/join — body: {"id": "node2", "addr": "node2:7000"}
func (h *REST) clusterJoin(c *gin.Context) {
	var req struct {
		ID   string `json:"id"`
		Addr string `json:"addr"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.ID == "" || req.Addr == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "id and addr are required"})
		return
	}
	if err := h.kv.AddVoter(req.ID, req.Addr); err != nil {
		c.JSON(statusFromError(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// ------- helpers -------

func readBody(c *gin.Context) ([]byte, error) {
	if c.Request.Body == nil {
		return nil, nil
	}
	buf := make([]byte, 0, 512)
	tmp := make([]byte, 512)
	for {
		n, err := c.Request.Body.Read(tmp)
		buf = append(buf, tmp[:n]...)
		if err != nil {
			break
		}
	}
	return buf, nil
}

func statusFromError(err error) int {
	if err == nil {
		return http.StatusOK
	}
	msg := err.Error()
	switch msg {
	case "cas mismatch":
		return http.StatusConflict
	case "no known leader":
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}
