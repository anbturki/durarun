package sqlstore

import "strings"

// RunTables are the tables of the engine's run state in the workflows schema; the
// installer test holds them equal to what the baseline creates.
var RunTables = []string{
	"app", "approval", "batch_pending", "control_action", "debounce_pending", "dedupe_entry",
	"namespace", "run_tag", "runner_endpoint", "runner_workflow",
	"usage_counter", "wait_token", "webhook_delivery", "webhook_delivery_attempt",
	"webhook_endpoint", "webhook_source", "webhook_source_delivery",
	"webhook_source_delivery_attempt", "workflow_definition", "workflow_event", "workflow_run",
	"workflow_run_timeline", "workflow_schedule", "workflow_step", "workflow_trigger",
}

// tableKind is which schema a table a statement names is qualified with.
type tableKind int

const (
	projectTable tableKind = iota + 1
	ownTable
)

var tableKinds = func() map[string]tableKind {
	kinds := map[string]tableKind{}
	for _, name := range RunTables {
		kinds[name] = projectTable
	}
	return kinds
}()

// schemas are the schemas a store qualifies each kind of table with; own names the
// tables an embedder keeps in the engine's own schema (WithOwnTables).
type schemas struct {
	run, engine string
	own         map[string]bool
}

func (s schemas) of(kind tableKind) string {
	if kind == ownTable {
		return s.engine
	}
	return s.run
}

func (s schemas) kindOf(table string) tableKind {
	if s.own[table] {
		return ownTable
	}
	return tableKinds[table]
}

// tableKeywords are the words a table name follows in the store's SQL.
var tableKeywords = map[string]bool{"from": true, "join": true, "into": true, "update": true, "table": true, "using": true}

// listKeywords open a list in which a comma is followed by another table.
var listKeywords = map[string]bool{"from": true, "using": true}

// qualifier walks one statement, prefixing a table name with the schema wherever SQL
// expects a table: after a table keyword, or after a comma inside a FROM list at the
// same depth. A name already qualified, quoted, in a literal or a comment is kept.
type qualifier struct {
	query       string
	schemas     schemas
	out         strings.Builder
	expectTable bool
	depth       int
	listDepths  map[int]bool
	afterDot    bool
}

// qualify answers query with every table it names schema-qualified, so a session whose
// search_path is pinned to pg_catalog, pg_temp still finds them and nothing another role
// could put on the path is ever read.
func qualify(query string, in schemas) string {
	q := &qualifier{query: query, schemas: in, listDepths: map[int]bool{}}
	q.out.Grow(len(query) + len(in.run)*4)
	for i := 0; i < len(query); {
		i = q.step(i)
	}
	return q.out.String()
}

func (q *qualifier) step(i int) int {
	c := q.query[i]
	switch {
	case c == '\'' || c == '"':
		return q.copyQuoted(i, c)
	case c == '-' && strings.HasPrefix(q.query[i:], "--"):
		return q.copyComment(i)
	case isIdentStart(c):
		return q.word(i)
	}
	q.punctuation(c)
	q.out.WriteByte(c)
	return i + 1
}

func (q *qualifier) punctuation(c byte) {
	switch c {
	case '(':
		q.depth++
		q.expectTable = false
	case ')':
		delete(q.listDepths, q.depth)
		q.depth--
		q.expectTable = false
	case ',':
		q.expectTable = q.listDepths[q.depth]
	case '.':
		q.afterDot = true
		return
	case ' ', '\t', '\n', '\r':
		return
	default:
		q.expectTable = false
	}
	q.afterDot = false
}

func (q *qualifier) word(i int) int {
	end := i + 1
	for end < len(q.query) && isIdentPart(q.query[end]) {
		end++
	}
	word := q.query[i:end]
	lower := strings.ToLower(word)
	kind := q.schemas.kindOf(word)
	qualifies := q.expectTable && !q.afterDot && kind != 0 && !q.followedByDot(end)
	if qualifies {
		q.out.WriteString(q.schemas.of(kind))
		q.out.WriteByte('.')
	}
	q.out.WriteString(word)
	q.afterDot = false
	q.track(lower, qualifies)
	return end
}

// track moves the expectation on: a table keyword expects a table next, a table or its
// alias keeps the list open, and any other keyword closes the list at this depth.
func (q *qualifier) track(lower string, wasTable bool) {
	if tableKeywords[lower] {
		q.expectTable = true
		if listKeywords[lower] {
			q.listDepths[q.depth] = true
		}
		return
	}
	q.expectTable = false
	if !wasTable && !q.listDepths[q.depth] {
		return
	}
	if isClauseKeyword(lower) {
		delete(q.listDepths, q.depth)
	}
}

func (q *qualifier) followedByDot(end int) bool {
	return end < len(q.query) && q.query[end] == '.'
}

func (q *qualifier) copyQuoted(i int, quote byte) int {
	end := i + 1
	for end < len(q.query) {
		if q.query[end] != quote {
			end++
			continue
		}
		if end+1 < len(q.query) && q.query[end+1] == quote {
			end += 2
			continue
		}
		end++
		break
	}
	q.out.WriteString(q.query[i:end])
	q.expectTable = false
	q.afterDot = false
	return end
}

func (q *qualifier) copyComment(i int) int {
	end := strings.IndexByte(q.query[i:], '\n')
	if end < 0 {
		end = len(q.query) - i
	}
	q.out.WriteString(q.query[i : i+end])
	return i + end
}

// clauseKeywords end a FROM list: whatever follows them is no longer a table.
var clauseKeywords = map[string]bool{
	"where": true, "on": true, "group": true, "order": true, "limit": true, "having": true,
	"window": true, "set": true, "values": true, "returning": true, "union": true,
	"except": true, "intersect": true, "for": true, "offset": true, "select": true,
	"fetch": true,
}

func isClauseKeyword(lower string) bool { return clauseKeywords[lower] }

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'
}
