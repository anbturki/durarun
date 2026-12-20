// Package problem writes the engine's RFC 9457 problem bodies from the codes table it embeds.
package problem

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"sync/atomic"
)

// problem-codes.json is a copy of the conformance codes file, never edited: go:embed
// cannot reach outside the module.
//
//go:generate cp ../../conformance/problem-codes.json problem-codes.json
//go:embed problem-codes.json
var codesFile []byte

// ContentType is the RFC 9457 media type of a problem body.
const ContentType = "application/problem+json"

// typeBase starts every problem's type: the shared file's rule, type is
// https://duraton.dev/problems/<code>.
const typeBase = "https://duraton.dev/problems/"

// TypeOf is the RFC 9457 type URI of code.
func TypeOf(code string) string {
	return typeBase + code
}

// Code is one error code's status and public wording.
type Code struct {
	Status int
	Title  string
	Detail string
}

var errCodesFile = errors.New("problem: the embedded codes file is invalid")

// The codes a status takes when no statusCodes entry names it (the shared file's rules).
const (
	codeForOtherClientStatus = "bad_request"
	codeForOtherStatus       = "internal"
)

type codesTable struct {
	codes    map[string]Code
	byStatus map[int]string
}

var current atomic.Pointer[codesTable]

// errCodesFixed is a file installed twice, or after the engine first wrote a problem.
var errCodesFixed = errors.New("problem: the codes are already installed or read")

func parsedCodes() (codesTable, error) {
	if table := current.Load(); table != nil {
		return *table, nil
	}
	table, err := parse(codesFile)
	if err != nil {
		return codesTable{}, err
	}
	current.CompareAndSwap(nil, &table)
	return *current.Load(), nil
}

// Use replaces the engine's codes with file's for the process: an embedder whose routes
// write codes of their own passes a file that holds every engine code, at its status, and
// theirs. It takes effect once, before the engine writes its first problem.
func Use(file []byte) error {
	table, err := parse(file)
	if err != nil {
		return err
	}
	own, err := parse(codesFile)
	if err != nil {
		return err
	}
	if err := keepsEngineCodes(own, table); err != nil {
		return err
	}
	if !current.CompareAndSwap(nil, &table) {
		return errCodesFixed
	}
	return nil
}

func keepsEngineCodes(own, given codesTable) error {
	for code, known := range own.codes {
		if given.codes[code].Status != known.Status {
			return fmt.Errorf("%w: %q is not kept at status %d", errCodesFile, code, known.Status)
		}
	}
	return nil
}

// Codes returns every code the engine may send, keyed by code; the map is the caller's own.
func Codes() (map[string]Code, error) {
	table, err := parsedCodes()
	if err != nil {
		return nil, err
	}
	return maps.Clone(table.codes), nil
}

// Lookup is one code's status and wording, false for a code the file does not hold.
func Lookup(code string) (Code, bool) {
	table, err := parsedCodes()
	if err != nil {
		return Code{}, false
	}
	known, found := table.codes[code]
	return known, found
}

// CodeForStatus is the generic problem code for a status: the code a status another
// component chose takes (a customer's function setting its own status, for one).
func CodeForStatus(status int) string {
	table, err := parsedCodes()
	if code, named := table.byStatus[status]; err == nil && named {
		return code
	}
	if status >= http.StatusBadRequest && status < http.StatusInternalServerError {
		return codeForOtherClientStatus
	}
	return codeForOtherStatus
}

func parse(file []byte) (codesTable, error) {
	var parsed struct {
		Vectors []struct {
			Code   string `json:"code"`
			Status int    `json:"status"`
			Title  string `json:"title"`
			Detail string `json:"detail"`
		} `json:"vectors"`
		StatusCodes []struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		} `json:"statusCodes"`
	}
	if err := json.Unmarshal(file, &parsed); err != nil {
		return codesTable{}, fmt.Errorf("%w: %w", errCodesFile, err)
	}
	if len(parsed.Vectors) == 0 {
		return codesTable{}, fmt.Errorf("%w: no codes", errCodesFile)
	}
	codes := make(map[string]Code, len(parsed.Vectors))
	for _, vector := range parsed.Vectors {
		if _, repeated := codes[vector.Code]; repeated {
			return codesTable{}, fmt.Errorf("%w: %q listed twice", errCodesFile, vector.Code)
		}
		if vector.Title != vector.Code || http.StatusText(vector.Status) == "" || vector.Detail == "" {
			return codesTable{}, fmt.Errorf("%w: %q has no title, status or detail of its own", errCodesFile, vector.Code)
		}
		codes[vector.Code] = Code{Status: vector.Status, Title: vector.Title, Detail: vector.Detail}
	}
	byStatus := make(map[int]string, len(parsed.StatusCodes))
	for _, entry := range parsed.StatusCodes {
		code, known := codes[entry.Code]
		if !known || code.Status != entry.Status {
			return codesTable{}, fmt.Errorf("%w: statusCodes names %q for %d", errCodesFile, entry.Code, entry.Status)
		}
		byStatus[entry.Status] = entry.Code
	}
	return codesTable{codes: codes, byStatus: byStatus}, nil
}
