package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafkagrep/internal/index"
	"kafkagrep/internal/scan"
)

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

var errMissing = errors.New("filter is not valid: topic and id are required")

// lookupRequest reads the parameters shared by /api/lookup and /api/search?id=.
func (s *Server) lookupRequest(q url.Values, topic string, limit int) (index.LookupRequest, error) {
	r := index.LookupRequest{Topic: topic, ID: q.Get("id"), Field: q.Get("field"), Limit: limit}
	if r.Topic == "" || r.ID == "" {
		return r, errMissing
	}
	if r.Field == "" {
		r.Field = s.cfg.Field(r.Topic)
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return r, errors.New("filter is not valid: limit")
		}
		r.Limit = n
	}
	r.FromOffset, _ = strconv.ParseInt(q.Get("from"), 10, 64)
	var err error
	r.Since, err = scan.ParseSince(q.Get("since"))
	return r, err
}

func (s *Server) lookup(w http.ResponseWriter, req *http.Request) {
	r, err := s.lookupRequest(req.URL.Query(), req.URL.Query().Get("topic"), 1)
	var res index.LookupResult
	if err == nil {
		res, err = index.Lookup(req.Context(), s.store, s.cfg.Brokers, r)
	}
	if err != nil {
		kind, msg := classifyError(err)
		code := map[string]int{"filter": 400, "topic": 404, "broker": 502}[kind]
		if code == 0 {
			code = 500
		}
		writeJSON(w, code, errorEvent{Kind: kind, Message: msg})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// TopicInfo is one topic and, when it is indexed, the state of its index.
type TopicInfo struct {
	Name  string        `json:"name"`
	Index *index.Status `json:"index"`
}

func (s *Server) topics(w http.ResponseWriter, req *http.Request) {
	byName := map[string]*index.Status{}
	for _, ix := range s.indexers {
		st := ix.Status()
		byName[st.Topic] = &st
	}
	names, err := s.brokerTopics(req.Context())
	if err != nil && len(byName) == 0 {
		_, msg := classifyError(err)
		writeJSON(w, http.StatusBadGateway, errorEvent{Kind: "broker", Message: msg})
		return
	}
	for _, n := range names {
		if _, ok := byName[n]; !ok {
			byName[n] = nil
		}
	}
	out := []TopicInfo{}
	for n, st := range byName {
		out = append(out, TopicInfo{n, st})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) brokerTopics(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Brokers...))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	all, err := kadm.NewClient(cl).ListTopics(ctx)
	if err != nil {
		return nil, err
	}
	return all.Names(), nil
}
