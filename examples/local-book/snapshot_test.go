package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// oneUpdate is a server that sends the update 101 to 105. Its snapshots have
// the update IDs in ids, and later ones that of the last. The stream ends after
// the last snapshot.
func oneUpdate(t *testing.T, ids ...int64) (c client, books *[]int64) {
	asked := make(chan struct{})
	snapshots := 0
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws/btcusdt@depth@100ms", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"e":"depthUpdate","E":1,"s":"BTCUSDT","U":101,"u":105,"b":[["9.00","2.0"]],"a":[]}`))
		<-asked
		_ = conn.Close(websocket.StatusServiceRestart, "")
	})
	mux.HandleFunc("GET /api/v3/depth", func(w http.ResponseWriter, _ *http.Request) {
		id := ids[min(snapshots, len(ids)-1)]
		if snapshots++; snapshots == len(ids) {
			close(asked)
		}
		fmt.Fprintf(w, `{"lastUpdateId":%d,"bids":[["9.00","1.0"],["8.00","1.0"]],"asks":[]}`, id)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	books = new([]int64)
	return client{ws: srv.URL, rest: srv.URL, symbol: "BTCUSDT", onBook: func(b *book) {
		*books = append(*books, b.id)
		if got := text(b.bids, b.asks); got != "8.00 1.0,9.00 2.0|" {
			t.Errorf("book %d is %s", b.id, got)
		}
	}}, books
}

func TestOldSnapshot(t *testing.T) {
	c, books := oneUpdate(t, 90, 100, 103)
	if err := c.follow(t.Context()); websocket.CloseStatus(err) != websocket.StatusServiceRestart {
		t.Errorf("the connection ended with %v", err)
	}
	if len(*books) != 1 || (*books)[0] != 105 {
		t.Errorf("got the books %v, want only 105", *books)
	}
}

// A client whose snapshots stay too old notices the end of its connection.
func TestStreamEndsBeforeTheSnapshot(t *testing.T) {
	c, books := oneUpdate(t, 90)
	ended := make(chan error, 1)
	go func() { ended <- c.follow(t.Context()) }()
	select {
	case err := <-ended:
		if websocket.CloseStatus(err) != websocket.StatusServiceRestart || len(*books) != 0 {
			t.Errorf("got the books %v and %v", *books, err)
		}
	case <-time.After(10 * time.Second):
		t.Error("the client still asks for snapshots")
	}
}
