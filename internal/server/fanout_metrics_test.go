package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"

	"github.com/JayChoi1736/liquiflow/internal/fanout"
	"github.com/JayChoi1736/liquiflow/internal/hub"
)

func TestFanoutMetrics(t *testing.T) {
	reg := fanout.New(fanout.DefaultOptions())
	stream := reg.Stream("s", fanout.Ordered)
	gateway := (&Server{Hub: hub.New(8), Fanout: reg}).Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/test-ws" {
			gateway.ServeHTTP(w, r)
			return
		}
		conn, err := reg.Accept(w, r, fanout.ConnOptions{})
		if err != nil {
			t.Error(err)
			return
		}
		if err := conn.Subscribe(0, stream); err != nil {
			t.Error(err)
		}
		stream.Publish(func(fanout.Variant) *fanout.Frame { return fanout.NewFrame(false, []byte("12345")) })
	}))
	defer srv.Close()
	conn, _, err := websocket.Dial(t.Context(), srv.URL+"/test-ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if _, _, err := conn.Read(t.Context()); err != nil {
		t.Fatal(err)
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, line := range []string{
		"liquiflow_subscribers 0", // the clients of /v1 are counted apart
		"liquiflow_ws_connections 1",
		"liquiflow_ws_streams 1",
		"liquiflow_ws_subscriptions 1",
		"liquiflow_ws_replaced_messages_total 0",
		`liquiflow_ws_slow_disconnects_total{reason="queue_full"} 0`,
		`liquiflow_ws_slow_disconnects_total{reason="queue_age"} 0`,
		"# TYPE liquiflow_ws_sent_messages_total counter",
		"# TYPE liquiflow_ws_sent_bytes_total counter",
		"# TYPE liquiflow_ws_send_delay_seconds histogram",
	} {
		if !strings.Contains(string(body), line+"\n") {
			t.Errorf("/metrics has no line %q:\n%s", line, body)
		}
	}
}
