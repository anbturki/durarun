package connectgw

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

const discardChunkBytes = 1 << 20

// writeLargeFrame streams one text frame of open, size filler bytes and close, so the test
// itself never holds the frame.
func writeLargeFrame(t *testing.T, ctx context.Context, ws *websocket.Conn, open string, size int64, closing string) {
	t.Helper()
	w, err := ws.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	_, _ = w.Write([]byte(open))
	chunk := bytes.Repeat([]byte("x"), discardChunkBytes)
	for written := int64(0); written < size; written += discardChunkBytes {
		if _, err := w.Write(chunk); err != nil {
			return
		}
	}
	_, _ = w.Write([]byte(closing))
	_ = w.Close()
}

// invokesOn dials as a runner that answers nothing and hands each invoke's id to ids.
func invokesOn(t *testing.T, ctx context.Context, wsURL string) (*websocket.Conn, chan string, chan error) {
	t.Helper()
	ws := fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}, nil)
	ids, ended := make(chan string, 4), make(chan error, 1)
	go func() {
		for {
			var env Envelope
			if err := wsjson.Read(ctx, ws, &env); err != nil {
				ended <- err
				return
			}
			if env.Type == msgInvoke {
				ids <- env.ID
			}
		}
	}()
	return ws, ids, ended
}

func invokeAsync(ctx context.Context, gw *Hub, url string) chan error {
	done := make(chan error, 1)
	go func() {
		_, err := gw.Client().Invoke(ctx, "", url, protocol.InvokeRequest{Event: protocol.Event{Name: "wf"}})
		done <- err
	}()
	return done
}

// A result above the cap that names no invoke while two are in flight cannot be
// attributed: the socket closes 1009 and both fail as a dropped socket, to be retried.
func TestAnUnattributedOversizeResultDropsTheSocket(t *testing.T) {
	gw, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ws, ids, ended := invokesOn(t, ctx, wsURL)
	url := waitResolve(t, store, "demo", "r1")
	first, second := invokeAsync(ctx, gw, url), invokeAsync(ctx, gw, url)
	<-ids
	<-ids

	writeLargeFrame(t, ctx, ws, `{"payload":{"status":200,"body":"`, 2*maxFrameBytes, `"},"type":"invoke.result"}`)

	for _, done := range []chan error{first, second} {
		if err := <-done; !errors.Is(err, domain.ErrRunnerUnreachable) {
			t.Fatalf("invoke = %v, want a dropped socket", err)
		}
	}
	if err := <-ended; websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("socket ended with %v, want 1009", err)
	}
}

// A frame past maxDiscardedFrameBytes is not read to its end: the library cuts the socket
// (1009), after the invoke it names fails output too large.
func TestAFrameAboveTheDiscardCeilingClosesTheSocket(t *testing.T) {
	gw, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ws, ids, ended := invokesOn(t, ctx, wsURL)
	url := waitResolve(t, store, "demo", "r1")
	invoked := invokeAsync(ctx, gw, url)
	id := <-ids

	writeLargeFrame(t, ctx, ws, `{"type":"invoke.result","id":"`+id+`","payload":{"status":200,"body":"`, maxDiscardedFrameBytes, `"}}`)

	var tooLarge *domain.OutputTooLargeError
	if err := <-invoked; !errors.As(err, &tooLarge) {
		t.Fatalf("invoke = %v, want output too large", err)
	}
	if err := <-ended; websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("socket ended with %v, want 1009", err)
	}
}
