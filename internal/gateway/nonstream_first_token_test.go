package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/provider"
)

// A non-streaming request is timed by the group's FirstToken to its
// response body too (#3788): a member that sends its headers and no body
// within it is let go before anything reaches the agent, and the next
// candidate answers. A whole reply the agent asked a stream for is started
// by its headers as before.
func TestNonstreamFirstResponseFallsBack(t *testing.T) {
	fresh(t)
	up := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.Header.Get("Authorization") == "Bearer k1" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(200)
			w.(http.Flusher).Flush() // headers alone must not count as content
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"ok","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"fallback answered"},"finish_reason":"stop"}]}`)
	})
	serveOn(t, "a", "k1", []string{"m"}, up, "k2")
	if err := provider.SaveGroup(provider.Group{Name: "G", Members: []string{"a/m"}, Routing: provider.Ordered, FirstToken: 1}); err != nil {
		t.Fatal(err)
	}
	s := New()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"group/g","stream":false,"messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "fallback answered") {
		t.Fatalf("want fallback JSON, got %d %s", w.Code, w.Body.String())
	}
	route := s.trace.routes[len(s.trace.routes)-1]
	if len(route.Tries) != 2 || route.Tries[0].Fail != failSlow {
		t.Fatalf("tries: %+v", route.Tries)
	}
}

// A whole reply whose body comes within the group's FirstToken is kept,
// and the next member is not asked.
func TestNonstreamFirstResponseInTimeIsKept(t *testing.T) {
	fresh(t)
	up := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		time.Sleep(300 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, chatOK)
	})
	serveOn(t, "a", "k", []string{"m"}, up)
	b := &scripted{replies: []reply{{200, "", chatOK}}}
	scriptedOn(t, "b", provider.Chat, b)
	if err := provider.SaveGroup(provider.Group{Name: "G", Members: []string{"a/m", "b/m"}, Routing: provider.Ordered, FirstToken: 1}); err != nil {
		t.Fatal(err)
	}
	s := New()
	code, body := postAs(t, s, "", `{"model":"group/g","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 || !strings.Contains(body, "hello") || b.n != 0 {
		t.Fatalf("%d %s (b asked %d)", code, body, b.n)
	}
	r := s.trace.routes[len(s.trace.routes)-1]
	if len(r.Tries) != 1 || r.Tries[0].Status != 200 {
		t.Fatalf("tries: %+v", r.Tries)
	}
}
