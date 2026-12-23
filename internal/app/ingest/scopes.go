package ingest

// eventDedupeScope and workflowDedupeScope namespace the shared dedupe table so a
// caller-supplied event id (per app) never collides with a workflow's derived
// idempotency key. The namespace is always the scope's second part, so its claims can be
// selected by it.
func eventDedupeScope(namespaceID, app string) string { return "evt:" + namespaceID + ":" + app }
func workflowDedupeScope(namespaceID, app, workflow string) string {
	return "idem:" + namespaceID + ":" + app + ":" + workflow
}
