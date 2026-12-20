import type { QueryValue } from "./http";
import type { ListRunsOptions, Tags, WatchTransitionsOptions } from "./types";

const TAG_PARAMETER_PREFIX = "tag.";
const KINDS_SEPARATOR = ",";

/** Each tag as its own `tag.<key>` query parameter. */
function tagParameters(tags: Tags | undefined): [string, QueryValue][] {
  return Object.entries(tags ?? {}).map(([key, value]) => [
    `${TAG_PARAMETER_PREFIX}${key}`,
    value,
  ]);
}

/** A transitions stream's filters as query parameters, its kinds comma-separated. */
export function watchParameters(
  watch: WatchTransitionsOptions,
): [string, QueryValue][] {
  return [
    ["kinds", watch.kinds?.join(KINDS_SEPARATOR)],
    ["since", watch.since],
    ["app", watch.app],
    ["workflow", watch.workflow],
    ["status", watch.status],
  ];
}

/** A run list's filters and paging, each tag as `tag.<key>`. */
export function runParameters(
  options: ListRunsOptions,
): [string, QueryValue][] {
  const { tags, ...fields } = options;
  return [...Object.entries(fields), ...tagParameters(tags)];
}
