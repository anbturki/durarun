package sqlstore

// tokenSumExpr sums a step's in+out tokens treating an unreported count as 0, so a
// step that priced without reporting tokens still contributes its cost. Qualified
// with the caller's alias since the AI scalars live on workflow_step.
func tokenSumExpr(alias string) string {
	return "CAST(SUM(" + tokenAddends(alias) + ") AS BIGINT)"
}

// tokenAddends is the one definition of "how many tokens did this step spend",
// shared by every rollup so they cannot drift apart. All four axes are summed
// because they are mutually exclusive (see protocol.Usage): ai_tokens_in is the
// uncached input only, so omitting the cache axes made a cache-heavy call meter as
// its uncached remainder alone.
//
// The throttle deliberately uses a narrower sum - see usageTokens in the
// orchestrator, which drops cache reads to mirror what providers exclude from
// their input rate limits. This one is the spend view, so it counts everything.
func tokenAddends(alias string) string {
	cols := []string{"ai_tokens_in", "ai_tokens_out", "ai_cache_read_tokens", "ai_cache_write_tokens"}
	out := ""
	for i, c := range cols {
		if i > 0 {
			out += " + "
		}
		out += "COALESCE(" + alias + c + ", 0)"
	}
	return out
}
