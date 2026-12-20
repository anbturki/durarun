package domain

// AppRunnerChange is one put or delete of a workflow of an app one runner serves alone,
// applied with that runner in one transaction. Runner carries the runner's identity; its
// workflow set is the app's stored workflows, and an empty BuildID keeps the stored one.
// With no workflow left the runner is removed.
type AppRunnerChange struct {
	NamespaceID    string
	App            string
	Workflow       *WorkflowDefinition
	DeleteWorkflow string
	Runner         RunnerRegistration
}
