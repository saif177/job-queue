package queue

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestKeyedEnqueueDeduplicates(t *testing.T) {
	q := New()
	id1, dup, err := q.EnqueueJobKeyed("order-1", "email", []byte("a"), PriorityNormal, time.Time{})
	if err != nil || dup {
		t.Fatalf("first: id=%d dup=%v err=%v", id1, dup, err)
	}
	id2, dup, err := q.EnqueueJobKeyed("order-1", "email", []byte("a"), PriorityHigh, time.Time{})
	if err != nil || !dup || id2 != id1 {
		t.Fatalf("second: id=%d dup=%v err=%v, want id %d dup", id2, dup, err, id1)
	}
	if n := len(q.List("")); n != 1 {
		t.Fatalf("got %d jobs, want 1", n)
	}
	// A different key (or no key) creates a new job.
	id3, dup, _ := q.EnqueueJobKeyed("order-2", "email", []byte("a"), PriorityNormal, time.Time{})
	id4, _ := q.EnqueueJob("email", []byte("a"))
	if dup || id3 == id1 || id4 == id1 || id3 == id4 {
		t.Fatalf("unexpected ids %d %d %d", id1, id3, id4)
	}
}

func TestKeyedEnqueueMismatch(t *testing.T) {
	q := New()
	q.EnqueueJobKeyed("k", "email", []byte("a"), PriorityNormal, time.Time{})
	for _, tc := range []struct{ typ, data string }{{"sms", "a"}, {"email", "b"}} {
		if _, _, err := q.EnqueueJobKeyed("k", tc.typ, []byte(tc.data), PriorityNormal, time.Time{}); !errors.Is(err, ErrKeyMismatch) {
			t.Fatalf("%v: err=%v, want ErrKeyMismatch", tc, err)
		}
	}
}

// A key stays reserved after the job finishes, so a late retry of the same
// submission doesn't run the work a second time.
func TestKeyHoldsAfterCompletion(t *testing.T) {
	q := New()
	id, _, _ := q.EnqueueJobKeyed("k", "t", nil, PriorityNormal, time.Time{})
	q.Register("t", func([]byte) error { return nil })
	j, _ := q.Dequeue()
	q.Complete(j.ID, nil)
	id2, dup, err := q.EnqueueJobKeyed("k", "t", nil, PriorityNormal, time.Time{})
	if err != nil || !dup || id2 != id {
		t.Fatalf("id=%d dup=%v err=%v", id2, dup, err)
	}
	if q.Len() != 0 {
		t.Fatal("duplicate re-queued the job")
	}
}

func TestKeySurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "k.db")
	open := func() *Queue {
		s, err := OpenSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		q, err := Open(s)
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	q := open()
	id, _, err := q.EnqueueJobKeyed("k", "t", []byte("x"), PriorityNormal, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	q.Close()

	q = open()
	defer q.Close()
	id2, dup, err := q.EnqueueJobKeyed("k", "t", []byte("x"), PriorityNormal, time.Time{})
	if err != nil || !dup || id2 != id {
		t.Fatalf("after restart: id=%d dup=%v err=%v", id2, dup, err)
	}
	if j, _ := q.Get(id); j.Key != "k" {
		t.Fatalf("key not persisted: %+v", j)
	}
}

func TestSharedKeyedEnqueueAcrossProcesses(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		a := newShared(t, open, "a", time.Minute)
		b := newShared(t, open, "b", time.Minute)
		ids := make(chan int, 10)
		dups := make(chan bool, 10)
		for i := 0; i < 10; i++ {
			q := a
			if i%2 == 1 {
				q = b
			}
			go func() {
				id, dup, err := q.EnqueueJobKeyed("same", "t", nil, PriorityNormal, time.Time{})
				if err != nil {
					t.Error(err)
				}
				ids <- id
				dups <- dup
			}()
		}
		first := <-ids
		created := 0
		if !<-dups {
			created++
		}
		for i := 1; i < 10; i++ {
			if id := <-ids; id != first {
				t.Errorf("got id %d and %d for one key", first, id)
			}
			if !<-dups {
				created++
			}
		}
		if created != 1 {
			t.Fatalf("%d submissions created a job, want exactly 1", created)
		}
		if n := len(a.List("")); n != 1 {
			t.Fatalf("%d jobs in store, want 1", n)
		}
		if _, _, err := b.EnqueueJobKeyed("same", "other", nil, PriorityNormal, time.Time{}); !errors.Is(err, ErrKeyMismatch) {
			t.Fatalf("err=%v, want ErrKeyMismatch", err)
		}
	})
}

func TestHTTPIdempotencyKey(t *testing.T) {
	q := New()
	q.Register("email", func([]byte) error { return nil })
	srv := httptest.NewServer(q.HTTPHandler())
	defer srv.Close()

	post := func(body, header string) *http.Response {
		req, _ := http.NewRequest("POST", srv.URL+"/jobs", strings.NewReader(body))
		if header != "" {
			req.Header.Set("Idempotency-Key", header)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}
	r1 := post(`{"type":"email","data":"a","idempotency_key":"abc"}`, "")
	if r1.StatusCode != 201 || r1.Header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("first: %d", r1.StatusCode)
	}
	r2 := post(`{"type":"email","data":"a"}`, "abc") // key via header
	if r2.StatusCode != 200 || r2.Header.Get("Idempotent-Replayed") != "true" || r2.Header.Get("Location") != r1.Header.Get("Location") {
		t.Fatalf("replay: %d %v", r2.StatusCode, r2.Header)
	}
	if r := post(`{"type":"email","data":"different","idempotency_key":"abc"}`, ""); r.StatusCode != 409 {
		t.Fatalf("mismatch: %d, want 409", r.StatusCode)
	}
	if r := post(`{"type":"email","idempotency_key":"x"}`, "y"); r.StatusCode != 400 {
		t.Fatalf("disagreeing keys: %d, want 400", r.StatusCode)
	}
	if n := len(q.List("")); n != 1 {
		t.Fatalf("%d jobs, want 1", n)
	}
}
