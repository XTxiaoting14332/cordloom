import { describe, expect, it } from 'vitest'
import { emptyPage, mergeById, mergeFirstPage, mergeNextPage, type PageState } from './pageState'

type Item = { id: number; v: string }
const key = (t: Item) => t.id
const cmp = (a: Item, b: Item) => a.id - b.id
const pg = (items: Item[], hasMore = false, nextCursor = '') => ({ items, hasMore, nextCursor })
const state = (items: Item[], hasMore = false, nextCursor = ''): PageState<Item> => ({
  ...emptyPage<Item>(),
  items,
  hasMore,
  nextCursor,
})

describe('mergeById', () => {
  it('dedupes by key with fresh winning and keeps sort order', () => {
    const out = mergeById(
      [
        { id: 3, v: 'new' },
        { id: 1, v: 'fresh' },
      ],
      [
        { id: 3, v: 'old' },
        { id: 2, v: 'kept' },
      ],
      key,
      cmp,
    )
    expect(out.map((i) => i.id)).toEqual([1, 2, 3])
    expect(out.find((i) => i.id === 3)?.v).toBe('new')
    expect(out.find((i) => i.id === 2)?.v).toBe('kept')
  })
})

describe('mergeFirstPage', () => {
  it('adopts the fresh cursor when no older history is retained', () => {
    const prev = state([{ id: 5, v: 'a' }], true, 'cur-old')
    const next = mergeFirstPage(prev, pg([{ id: 5, v: 'a' }, { id: 6, v: 'b' }], true, 'cur-new'), key, cmp)
    expect(next.nextCursor).toBe('cur-new')
    expect(next.hasMore).toBe(true)
    expect(next.items.map((i) => i.id)).toEqual([5, 6])
  })

  it('keeps the deep cursor and hasMore when older pages are retained', () => {
    // User already loaded down to id 1; refresh returns newest page ids 8-10.
    const prev = state(
      [
        { id: 1, v: 'a' },
        { id: 8, v: 'b' },
        { id: 9, v: 'c' },
        { id: 10, v: 'd' },
      ],
      true,
      'deep-cursor',
    )
    const fresh = pg(
      [
        { id: 8, v: 'b2' },
        { id: 9, v: 'c' },
        { id: 10, v: 'd' },
        { id: 11, v: 'e' },
      ],
      true,
      'shallow-cursor',
    )
    const next = mergeFirstPage(prev, fresh, key, cmp)
    expect(next.nextCursor).toBe('deep-cursor')
    expect(next.hasMore).toBe(true)
    // Fresh values win on overlap; retained older item survives.
    expect(next.items.map((i) => i.id)).toEqual([1, 8, 9, 10, 11])
    expect(next.items.find((i) => i.id === 8)?.v).toBe('b2')
  })

  it('adopts terminal hasMore=false once the beginning is reached', () => {
    const prev = state([{ id: 1, v: 'a' }, { id: 2, v: 'b' }], false, '')
    const next = mergeFirstPage(prev, pg([{ id: 1, v: 'a' }, { id: 2, v: 'b' }], false, ''), key, cmp)
    expect(next.hasMore).toBe(false)
    expect(next.nextCursor).toBe('')
  })
})

describe('mergeNextPage', () => {
  it('merges an older page and adopts its cursor', () => {
    const prev = state(
      [
        { id: 8, v: 'h' },
        { id: 9, v: 'i' },
      ],
      true,
      'cur-8',
    )
    const next = mergeNextPage(prev, pg([{ id: 5, v: 'e' }, { id: 6, v: 'f' }, { id: 7, v: 'g' }], true, 'cur-5'), key, cmp)
    expect(next.items.map((i) => i.id)).toEqual([5, 6, 7, 8, 9])
    expect(next.nextCursor).toBe('cur-5')
    expect(next.hasMore).toBe(true)
    expect(next.loadingMore).toBe(false)
  })
})
