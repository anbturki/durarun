interface CursorPage<T> {
  readonly data: readonly T[];
  readonly nextCursor: string | null;
}

/** Every item of every page, reading the next page only when the caller asks for more. */
export async function* everyItem<T>(
  pageAfter: (cursor: string | undefined) => Promise<CursorPage<T>>,
): AsyncGenerator<T, void, undefined> {
  let cursor: string | undefined;
  do {
    const page = await pageAfter(cursor);
    yield* page.data;
    cursor = page.nextCursor ?? undefined;
  } while (cursor !== undefined);
}
