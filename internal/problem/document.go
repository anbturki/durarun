package problem

import (
	"encoding/json"
	"net/http"
)

// Document is one RFC 9457 problem body, the public wording of its code only.
type Document struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
	Code   string `json:"code"`
}

// fallbackStatus answers a code the table lacks, so no caller writes status 0.
const fallbackStatus = http.StatusInternalServerError

// DocumentOf is code's problem; a code the table lacks answers as internal.
func DocumentOf(code string) Document {
	known, found := Lookup(code)
	if !found {
		code = codeForOtherStatus
		known, found = Lookup(code)
	}
	if !found {
		known = Code{Status: fallbackStatus, Title: code, Detail: http.StatusText(fallbackStatus)}
	}
	return Document{Type: TypeOf(code), Title: code, Status: known.Status, Detail: known.Detail, Code: code}
}

// Write answers code's problem; headers the caller set before stay.
func Write(w http.ResponseWriter, code string) {
	document := DocumentOf(code)
	w.Header().Set("Content-Type", ContentType)
	w.WriteHeader(document.Status)
	_ = json.NewEncoder(w).Encode(document)
}
