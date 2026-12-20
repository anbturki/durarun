package domain

import "context"

type namespaceCtxKey struct{}

type actorCtxKey struct{}

type humanActorCtxKey struct{}

type decisionSurfaceCtxKey struct{}

// ContextWithActor carries the label of the API key behind a request so the
// control-action audit log can attribute who drove an action.
func ContextWithActor(ctx context.Context, actor string) context.Context {
	return context.WithValue(ctx, actorCtxKey{}, actor)
}

// ContextWithHumanActor records whether the actor names a person rather than a
// credential. Only a signed-in session's key that supplied a valid actor identifies a human, so
// this is narrower than "the request authenticated" and narrower than the actor being
// non-empty.
func ContextWithHumanActor(ctx context.Context, human bool) context.Context {
	return context.WithValue(ctx, humanActorCtxKey{}, human)
}

// ActorIsHuman reports whether the actor on this context names a person. Absent -
// an unauthenticated path - answers false, so a gate built
// on this refuses rather than opens when it cannot tell.
func ActorIsHuman(ctx context.Context) bool {
	human, ok := ctx.Value(humanActorCtxKey{}).(bool)
	return ok && human
}

// ActorFromContext returns the actor label placed by the auth layer, or "" when
// none is set (a non-authenticated path).
func ActorFromContext(ctx context.Context) string {
	if actor, ok := ctx.Value(actorCtxKey{}).(string); ok {
		return actor
	}
	return ""
}

// ContextWithDecisionSurface carries which surface a request arrived through, so a
// decision records how it was made and not only who made it.
func ContextWithDecisionSurface(ctx context.Context, via DecidedVia) context.Context {
	return context.WithValue(ctx, decisionSurfaceCtxKey{}, via)
}

// DecisionSurfaceFromContext returns the surface placed by the auth layer. Absent -
// an unauthenticated path - answers unrecorded, which claims
// nothing rather than claiming the weakest surface.
func DecisionSurfaceFromContext(ctx context.Context) DecidedVia {
	via, ok := ctx.Value(decisionSurfaceCtxKey{}).(DecidedVia)
	if !ok || !via.Valid() {
		return DecidedViaUnrecorded
	}
	return via
}

// ContextWithNamespace carries the request's resolved tenant namespace so adapters share one
// namespace-resolution result across transports (HTTP and the connect gateway).
func ContextWithNamespace(ctx context.Context, namespace string) context.Context {
	return context.WithValue(ctx, namespaceCtxKey{}, namespace)
}

// NamespaceFromContext returns the namespace placed by the auth layer, or "" when nothing
// set it. Empty never falls back to a default: the store refuses a write with no namespace
// and a read with none matches no rows.
func NamespaceFromContext(ctx context.Context) string {
	namespace, _ := ctx.Value(namespaceCtxKey{}).(string)
	return namespace
}
