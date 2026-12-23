package fake

import (
	"encoding/json"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

func addInt(sum *int64, v int64) *int64 {
	if sum == nil {
		return &v
	}
	total := *sum + v
	return &total
}

func addFloat(sum *float64, v float64) *float64 {
	if sum == nil {
		return &v
	}
	total := *sum + v
	return &total
}

func cloneInt(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func parseStepError(raw json.RawMessage) *protocol.StepError {
	if len(raw) == 0 {
		return nil
	}
	var e protocol.StepError
	if json.Unmarshal(raw, &e) != nil {
		return nil
	}
	return &e
}

func parsePausedBy(raw json.RawMessage) *domain.PausedBy {
	if len(raw) == 0 {
		return nil
	}
	var p domain.PausedBy
	if json.Unmarshal(raw, &p) != nil {
		return nil
	}
	return &p
}

func parseForkSpec(raw json.RawMessage) *domain.ForkSpec {
	if len(raw) == 0 {
		return nil
	}
	var f domain.ForkSpec
	if json.Unmarshal(raw, &f) != nil {
		return nil
	}
	return &f
}
