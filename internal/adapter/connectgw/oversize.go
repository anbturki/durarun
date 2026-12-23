package connectgw

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/coder/websocket"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// The envelope and result fields an oversize frame is read for.
const (
	typeKey    = "type"
	idKey      = "id"
	payloadKey = "payload"
	bodyKey    = "body"
)

// maxDiscardedFrameBytes is the largest frame the read loop reads to its end: a frame
// above maxFrameBytes is discarded in bounded reads so the socket stays up, and only one
// past this is cut by the library (1009), so a runner cannot keep the loop discarding.
const maxDiscardedFrameBytes = 64 * maxFrameBytes

// errFrameDiscarded is a frame above maxFrameBytes read to its end and dropped.
var errFrameDiscarded = errors.New("connectgw: frame above the message limit discarded")

// readEnvelope reads one frame as wsjson.Read does. A frame above maxFrameBytes answers
// its first maxFrameBytes, so it can be attributed, with errFrameDiscarded once the rest
// is discarded, or with the read's error when the discard failed.
func readEnvelope(ctx context.Context, ws *websocket.Conn) (Envelope, []byte, error) {
	_, r, err := ws.Reader(ctx)
	if err != nil {
		return Envelope{}, nil, err
	}
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(io.LimitReader(r, maxFrameBytes+1)); err != nil {
		return Envelope{}, nil, err
	}
	if buf.Len() > maxFrameBytes {
		prefix := buf.Bytes()[:maxFrameBytes]
		if _, err := io.Copy(io.Discard, r); err != nil {
			return Envelope{}, prefix, err
		}
		return Envelope{}, prefix, errFrameDiscarded
	}
	var env Envelope
	if err := json.Unmarshal(buf.Bytes(), &env); err != nil {
		_ = ws.Close(websocket.StatusInvalidFramePayloadData, "failed to unmarshal JSON")
		return Envelope{}, nil, fmt.Errorf("failed to unmarshal JSON: %w", err)
	}
	return env, nil, nil
}

// failOversize fails the invoke a frame above maxFrameBytes answered with output too
// large, so its step fails instead of the pass retrying as a dropped socket forever. The
// frame is the one whose id it names, else the connection's only invoke in flight. It
// answers false when the frame matched no invoke: the caller closes the socket (1009), so
// every invoke on it fails as a dropped socket and is retried.
func (g *Hub) failOversize(c *conn, prefix []byte) bool {
	frame := readOversize(prefix)
	if frame.typ != "" && frame.typ != msgResult {
		g.log.Warn("runner frame above the message limit", "connId", c.id, "type", frame.typ)
		return false
	}
	id := frame.id
	if !c.isPending(id) {
		id = c.onlyPending()
	}
	if id == "" {
		g.log.Warn("runner result above the message limit matched no single invoke", "connId", c.id)
		return false
	}
	c.deliver(id, invokeReply{err: &domain.OutputTooLargeError{Step: frame.step, LimitBytes: maxFrameBytes}})
	g.log.Warn("runner result above the message limit", "connId", c.id, "step", frame.step)
	return true
}

type oversizeFrame struct{ typ, id, step string }

// readOversize reads what the first bytes of a cut frame say: its type and id when they
// come before the payload (as the SDK sends them), and the step the cut fell in.
func readOversize(prefix []byte) oversizeFrame {
	var frame oversizeFrame
	dec := json.NewDecoder(bytes.NewReader(prefix))
	if !protocol.OpensJSON(dec, '{') {
		return frame
	}
	for dec.More() {
		key, ok := protocol.NextJSONString(dec)
		if !ok {
			return frame
		}
		switch key {
		case typeKey:
			frame.typ, _ = protocol.NextJSONString(dec)
		case idKey:
			frame.id, _ = protocol.NextJSONString(dec)
		case payloadKey:
			frame.step = cutStepInPayload(dec, prefix)
			return frame
		default:
			if protocol.SkipJSONValue(dec) != nil {
				return frame
			}
		}
	}
	return frame
}

func cutStepInPayload(dec *json.Decoder, prefix []byte) string {
	if !protocol.OpensJSON(dec, '{') {
		return ""
	}
	for dec.More() {
		key, ok := protocol.NextJSONString(dec)
		if !ok {
			return ""
		}
		if key == bodyKey {
			rest := bytes.TrimLeft(prefix[dec.InputOffset():], " \t\r\n:")
			return protocol.CutStep(rest)
		}
		if protocol.SkipJSONValue(dec) != nil {
			return ""
		}
	}
	return ""
}
