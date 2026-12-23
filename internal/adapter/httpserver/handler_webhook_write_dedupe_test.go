package httpserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/protocol"
)

type webhookWrite struct {
	method string
	path   string
	body   string
}

var dedupedWebhookWrites = map[string]webhookWrite{
	"create":    {http.MethodPost, "/webhook_endpoints", `{"url":"https://hooks/x","eventTypes":["workflows/run.failed"],"dedupeId":"k1"}`},
	"update":    {http.MethodPatch, "/webhook_endpoints/ep_1", `{"enabled":false,"dedupeId":"k1"}`},
	"rotate":    {http.MethodPatch, "/webhook_endpoints/ep_1", `{"rotateSecret":true,"dedupeId":"k1"}`},
	"test":      {http.MethodPost, "/webhook_endpoints/ep_1/test", `{"dedupeId":"k1"}`},
	"redeliver": {http.MethodPost, "/webhook_deliveries/whd_1/redeliver", `{"dedupeId":"k1"}`},
}

func serveWebhookWrite(cfg *fakeWebhookConfig, write webhookWrite, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	testRoutes(crudDeps(cfg)).ServeHTTP(rec, httptest.NewRequest(write.method, write.path, strings.NewReader(body)))
	return rec
}

func (f *fakeWebhookConfig) seenDedupeID() string {
	switch {
	case f.lastInput.DedupeID != "":
		return f.lastInput.DedupeID
	case f.lastPatch.DedupeID != "":
		return f.lastPatch.DedupeID
	}
	return f.lastDedupeID
}

func TestEveryWebhookWriteTakesADedupeID(t *testing.T) {
	for name, write := range dedupedWebhookWrites {
		t.Run(name, func(t *testing.T) {
			cfg := &fakeWebhookConfig{createdSecret: "whsec_x"}
			rec := serveWebhookWrite(cfg, write, write.body)
			if rec.Code >= http.StatusBadRequest {
				t.Fatalf("status = %d %s", rec.Code, rec.Body.String())
			}
			if got := cfg.seenDedupeID(); got != "k1" {
				t.Fatalf("dedupe id passed = %q, want k1", got)
			}
		})
	}
}

func TestADedupedWebhookWriteAnswers202DedupedWithNoSecret(t *testing.T) {
	for name, write := range dedupedWebhookWrites {
		t.Run(name, func(t *testing.T) {
			cfg := &fakeWebhookConfig{
				createErr: webhookcfg.ErrDeduped, updateErr: webhookcfg.ErrDeduped,
				testErr: webhookcfg.ErrDeduped, redeliverErr: webhookcfg.ErrDeduped,
			}
			rec := serveWebhookWrite(cfg, write, write.body)
			var body map[string]any
			_ = json.Unmarshal(rec.Body.Bytes(), &body)
			if rec.Code != http.StatusAccepted || body["deduped"] != true || len(body) != 1 {
				t.Fatalf("answer = %d %s, want 202 {\"deduped\":true} alone", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestAWebhookWriteDedupeIDIsHeldToTheStartsBounds(t *testing.T) {
	bad := map[string]string{
		"too long": strings.Repeat("a", protocol.MaxDedupeIDLen+1),
		"a NUL":    "d\x001",
	}
	for name, write := range dedupedWebhookWrites {
		for what, id := range bad {
			t.Run(name+" "+what, func(t *testing.T) {
				cfg := &fakeWebhookConfig{createdSecret: "whsec_x"}
				encoded, _ := json.Marshal(id)
				body := strings.Replace(write.body, `"k1"`, string(encoded), 1)
				rec := serveWebhookWrite(cfg, write, body)
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("status = %d %s, want 400", rec.Code, rec.Body.String())
				}
				if cfg.seenDedupeID() != "" {
					t.Fatal("a refused dedupe id reached the write")
				}
			})
		}
	}
}

func TestATestSendAndRedeliveryStillTakeNoBody(t *testing.T) {
	for _, name := range []string{"test", "redeliver"} {
		t.Run(name, func(t *testing.T) {
			write := dedupedWebhookWrites[name]
			rec := serveWebhookWrite(&fakeWebhookConfig{}, write, "")
			if rec.Code >= http.StatusBadRequest {
				t.Fatalf("bodyless %s = %d %s", name, rec.Code, rec.Body.String())
			}
			if rec = serveWebhookWrite(&fakeWebhookConfig{}, write, `{"other":1}`); rec.Code != http.StatusBadRequest {
				t.Fatalf("an unknown field = %d, want 400", rec.Code)
			}
		})
	}
}
