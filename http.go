package queue

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"
)

// jobView is the JSON representation of a Job.
type jobView struct {
	ID         int        `json:"id"`
	Type       string     `json:"type,omitempty"`
	Key        string     `json:"idempotency_key,omitempty"`
	Data       string     `json:"data,omitempty"`
	Status     Status     `json:"status"`
	Priority   string     `json:"priority"`
	Attempts   int        `json:"attempts"`
	Error      string     `json:"error,omitempty"`
	EnqueuedAt time.Time  `json:"enqueued_at"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	RunAt      *time.Time `json:"run_at,omitempty"`
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func toView(j Job) jobView {
	v := jobView{
		ID: j.ID, Type: j.Type, Key: j.Key, Data: string(j.Data), Status: j.Status,
		Priority: j.Priority.String(), Attempts: j.Attempts, EnqueuedAt: j.EnqueuedAt,
		StartedAt: timePtr(j.StartedAt), FinishedAt: timePtr(j.FinishedAt), RunAt: timePtr(j.RunAt),
	}
	if j.Err != nil {
		v.Error = j.Err.Error()
	}
	return v
}

type submitRequest struct {
	Type     string `json:"type"`
	Data     string `json:"data"`
	Priority string `json:"priority"`        // "low", "normal" (default), "high"
	RunAt    string `json:"run_at"`          // optional RFC 3339 timestamp to schedule the job
	Key      string `json:"idempotency_key"` // optional; also accepted as the Idempotency-Key header
	Delay    string `json:"delay"`           // optional Go duration (e.g. "30s"); exclusive with run_at
}

// HTTPHandler returns an http.Handler exposing the queue over a JSON API:
//
//	POST /jobs        {"type","data","priority","run_at"|"delay"} -> 201 job
//	GET  /jobs/{id}   -> job
//	GET  /jobs        ?status=pending|running|... -> {"jobs":[...]}
//	POST /jobs/{id}/cancel  cancel a pending job (409 if not pending)
//	POST /jobs/{id}/retry   requeue a failed/dead/cancelled job (409 otherwise)
//	GET  /            simple HTML dashboard (list, filter, retry, cancel)
//
// Only typed jobs (registered handlers) can be submitted over HTTP.
func (q *Queue) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", q.httpSubmit)
	mux.HandleFunc("GET /jobs/{id}", q.httpGet)
	mux.HandleFunc("GET /jobs", q.httpList)
	mux.HandleFunc("POST /jobs/{id}/cancel", q.httpAction(q.Cancel))
	mux.HandleFunc("POST /jobs/{id}/retry", q.httpAction(q.Retry))
	mux.HandleFunc("GET /metrics", q.httpMetrics)
	mux.HandleFunc("GET /{$}", dashboard)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func parsePriority(s string) (Priority, bool) {
	switch s {
	case "", "normal":
		return PriorityNormal, true
	case "low":
		return PriorityLow, true
	case "high":
		return PriorityHigh, true
	}
	return 0, false
}

func (q *Queue) httpSubmit(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var req submitRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if req.Type == "" {
		writeError(w, http.StatusBadRequest, "type is required")
		return
	}
	p, ok := parsePriority(req.Priority)
	if !ok {
		writeError(w, http.StatusBadRequest, "priority must be low, normal or high")
		return
	}
	var runAt time.Time
	if req.RunAt != "" && req.Delay != "" {
		writeError(w, http.StatusBadRequest, "run_at and delay are mutually exclusive")
		return
	}
	if req.RunAt != "" {
		t, err := time.Parse(time.RFC3339, req.RunAt)
		if err != nil {
			writeError(w, http.StatusBadRequest, "run_at must be an RFC 3339 timestamp")
			return
		}
		runAt = t
	}
	if req.Delay != "" {
		d, err := time.ParseDuration(req.Delay)
		if err != nil || d < 0 {
			writeError(w, http.StatusBadRequest, "delay must be a non-negative duration like 30s")
			return
		}
		runAt = q.now().Add(d)
	}
	q.mu.Lock()
	_, registered := q.handlers[req.Type]
	q.mu.Unlock()
	if !registered {
		writeError(w, http.StatusBadRequest, "no handler registered for job type "+strconv.Quote(req.Type))
		return
	}
	key := req.Key
	if h := r.Header.Get("Idempotency-Key"); h != "" {
		if key != "" && key != h {
			writeError(w, http.StatusBadRequest, "idempotency_key and Idempotency-Key header disagree")
			return
		}
		key = h
	}
	id, dup, err := q.EnqueueJobKeyed(key, req.Type, []byte(req.Data), p, runAt)
	if errors.Is(err, ErrKeyMismatch) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	job, _ := q.Get(id)
	w.Header().Set("Location", "/jobs/"+strconv.Itoa(id))
	if dup { // replay of an earlier submission: report the original job
		w.Header().Set("Idempotent-Replayed", "true")
		writeJSON(w, http.StatusOK, toView(job))
		return
	}
	writeJSON(w, http.StatusCreated, toView(job))
}

func (q *Queue) httpGet(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return
	}
	job, ok := q.Get(id)
	if !ok {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	writeJSON(w, http.StatusOK, toView(job))
}

func (q *Queue) httpList(w http.ResponseWriter, r *http.Request) {
	status := Status(r.URL.Query().Get("status"))
	switch status {
	case "", StatusPending, StatusRunning, StatusSucceeded, StatusFailed, StatusDead, StatusCancelled:
	default:
		writeError(w, http.StatusBadRequest, "unknown status "+strconv.Quote(string(status)))
		return
	}
	jobs := q.List(status)
	views := make([]jobView, len(jobs))
	for i, j := range jobs {
		views[i] = toView(j)
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": views})
}

// httpAction adapts a state-changing Queue method (Cancel, Retry) to a handler
// that returns the updated job, 404 for unknown IDs and 409 for invalid states.
func (q *Queue) httpAction(act func(id int) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid job id")
			return
		}
		if _, ok := q.Get(id); !ok {
			writeError(w, http.StatusNotFound, "job not found")
			return
		}
		if err := act(id); err != nil {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		job, _ := q.Get(id)
		writeJSON(w, http.StatusOK, toView(job))
	}
}
