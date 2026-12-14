// PageState tracks one paginated list: loaded items plus the cursor/hasMore
// describing the next page in the fetch direction (older records for every
// endpoint here).
export interface PageState<T> {
  items: T[]
  hasMore: boolean
  nextCursor: string
  loadingMore: boolean
}

export function emptyPage<T>(): PageState<T> {
  return { items: [], hasMore: false, nextCursor: '', loadingMore: false }
}

// mergeById unions fresh items with retained ones by key; fresh wins on
// overlap so updated fields (e.g. approval status) propagate.
export function mergeById<T>(
  fresh: T[],
  retained: T[],
  key: (t: T) => string | number,
  cmp: (a: T, b: T) => number,
): T[] {
  const freshKeys = new Set(fresh.map(key))
  const merged = [...fresh, ...retained.filter((t) => !freshKeys.has(key(t)))]
  return merged.sort(cmp)
}

// mergeFirstPage handles a first-page refresh: it merges the fresh page with
// already-loaded older pages and keeps the deep cursor/hasMore whenever
// retained history exists, so "load more/earlier" never regresses and
// refetches the same range.
export function mergeFirstPage<T>(
  prev: PageState<T>,
  page: { items: T[]; hasMore: boolean; nextCursor: string },
  key: (t: T) => string | number,
  cmp: (a: T, b: T) => number,
): PageState<T> {
  const freshKeys = new Set(page.items.map(key))
  const retainedOlder = prev.items.some((t) => !freshKeys.has(key(t)))
  return {
    items: mergeById(page.items, prev.items, key, cmp),
    hasMore: retainedOlder ? prev.hasMore : page.hasMore,
    nextCursor: retainedOlder ? prev.nextCursor : page.nextCursor,
    loadingMore: prev.loadingMore,
  }
}

// mergeNextPage handles a continuation fetch (older page for runs/approvals,
// earlier page for messages): items merge by id and the page's own cursor is
// adopted because it always extends the loaded range.
export function mergeNextPage<T>(
  prev: PageState<T>,
  page: { items: T[]; hasMore: boolean; nextCursor: string },
  key: (t: T) => string | number,
  cmp: (a: T, b: T) => number,
): PageState<T> {
  return {
    items: mergeById(page.items, prev.items, key, cmp),
    hasMore: page.hasMore,
    nextCursor: page.nextCursor,
    loadingMore: false,
  }
}
