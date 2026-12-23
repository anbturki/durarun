package domain_test

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/anbturki/durarun/domain"
)

const eventDataVectorsPath = "../conformance/webhook-event-data.json"

const eventDataContract = "durarun.webhook-event-data.v1"

type eventDataField struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Required bool   `json:"required"`
}

type eventDataFile struct {
	Meta struct {
		Contract string `json:"contract"`
	} `json:"meta"`
	Shapes []struct {
		Name   string `json:"name"`
		Events []struct {
			Type    domain.WebhookEventType `json:"type"`
			Version int                     `json:"version"`
		} `json:"events"`
		Fields []eventDataField `json:"fields"`
	} `json:"shapes"`
	Cases []struct {
		Name  string          `json:"name"`
		Shape string          `json:"shape"`
		Data  json.RawMessage `json:"data"`
	} `json:"cases"`
}

var eventDataTypes = map[string]reflect.Type{
	"endpoint":           reflect.TypeFor[domain.WebhookEndpointEventData](),
	"delivery_exhausted": reflect.TypeFor[domain.WebhookDeliveryExhaustedData](),
	"thin":               reflect.TypeFor[domain.WebhookThinData](),
}

var fieldTypeOfKind = map[reflect.Kind]string{
	reflect.String: "string",
	reflect.Int:    "integer",
	reflect.Bool:   "boolean",
}

func readEventData(t *testing.T) eventDataFile {
	t.Helper()
	raw, err := os.ReadFile(eventDataVectorsPath)
	if err != nil {
		t.Fatalf("read event data vectors: %v", err)
	}
	var file eventDataFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("parse event data vectors: %v", err)
	}
	if file.Meta.Contract != eventDataContract {
		t.Fatalf("contract = %q, want %q", file.Meta.Contract, eventDataContract)
	}
	if len(file.Shapes) == 0 || len(file.Cases) == 0 {
		t.Fatal("the shared file holds no shapes or no cases")
	}
	return file
}

func fieldsOf(typ reflect.Type) []eventDataField {
	fields := make([]eventDataField, 0, typ.NumField())
	for i := range typ.NumField() {
		field := typ.Field(i)
		name, options, _ := strings.Cut(field.Tag.Get("json"), ",")
		fields = append(fields, eventDataField{
			Name:     name,
			Type:     fieldTypeOfKind[field.Type.Kind()],
			Required: options != "omitempty",
		})
	}
	return fields
}

func TestWebhookEventDataIsTheSharedFile(t *testing.T) {
	file := readEventData(t)
	if len(file.Shapes) != len(eventDataTypes) {
		t.Errorf("the shared file has %d shapes, the engine %d", len(file.Shapes), len(eventDataTypes))
	}
	var shaped []domain.WebhookEventType
	for _, shape := range file.Shapes {
		typ, known := eventDataTypes[shape.Name]
		if !known {
			t.Errorf("shape %s: no engine type", shape.Name)
			continue
		}
		if got := fieldsOf(typ); !slices.Equal(got, shape.Fields) {
			t.Errorf("shape %s: %s fields = %+v, the shared file says %+v", shape.Name, typ.Name(), got, shape.Fields)
		}
		for _, event := range shape.Events {
			shaped = append(shaped, event.Type)
		}
	}
	slices.Sort(shaped)
	engineSent := slices.Clone(domain.WebhookEngineEventNames)
	slices.Sort(engineSent)
	if !slices.Equal(shaped, engineSent) {
		t.Errorf("shaped events = %v, WebhookEngineEventNames %v", shaped, engineSent)
	}
}

func TestWebhookEventDataCasesRoundTrip(t *testing.T) {
	for _, c := range readEventData(t).Cases {
		typ, known := eventDataTypes[c.Shape]
		if !known {
			t.Errorf("%s: no engine type for shape %s", c.Name, c.Shape)
			continue
		}
		value := reflect.New(typ).Interface()
		decoder := json.NewDecoder(bytes.NewReader(c.Data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(value); err != nil {
			t.Errorf("%s: decode into %s: %v", c.Name, typ.Name(), err)
			continue
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("%s: encode: %v", c.Name, err)
		}
		var want, got any
		if err := json.Unmarshal(c.Data, &want); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		if err := json.Unmarshal(encoded, &got); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the engine sends %s, the shared file says %s", c.Name, encoded, c.Data)
		}
	}
}
