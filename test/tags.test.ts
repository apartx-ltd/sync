import { describe, expect, it, vi } from 'vitest'
import { TAGS, TAGS_VERSION, RETAG, TagError, tagRules, type TagFunction } from '../src/server-mongo/tags'

type Ctx = { props: string[] }

const rules = (extra?: { tags?: TagFunction<Ctx>; version?: number }) =>
  tagRules<Ctx>({
    access: [
      { field: 'propertyId', values: (c) => c.props },
      { field: 'tenantId', values: () => ['U7'] },
    ],
    ...extra,
  })

describe('tagRules docTags', () => {
  it('exposes the service field names', () => {
    expect([TAGS, TAGS_VERSION, RETAG]).toEqual(['_tags', '_tv', '~retag'])
  })

  it('makes a tag per field rule', () => {
    expect(rules().docTags({ _id: 'd1', propertyId: 'P1', tenantId: 'U7' })).toEqual(['propertyId:P1', 'tenantId:U7'])
  })

  it('takes one tag per array element, unique and sorted; numbers are stringified', () => {
    const r = tagRules<Ctx>({ access: [{ field: 'participants', values: () => [] }, { field: 'n', values: () => [] }] })
    expect(r.docTags({ _id: 'd', participants: ['u2', 'u1', 'u2'], n: 5 })).toEqual(['n:5', 'participants:u1', 'participants:u2'])
  })

  it('gives nothing for null, [] or a missing field', () => {
    const r = rules()
    expect(r.docTags({ _id: 'd', propertyId: null })).toEqual([])
    expect(r.docTags({ _id: 'd', propertyId: [] })).toEqual([])
    expect(r.docTags({ _id: 'd' })).toEqual([])
  })

  it('throws TagError on unreadable values, naming the doc and the field', () => {
    const r = rules()
    for (const bad of [{ a: 1 }, new Date(), true, NaN, Infinity, ['ok', {}]]) {
      const err = (() => {
        try {
          r.docTags({ _id: 'd1', propertyId: bad })
        } catch (e) {
          return e
        }
      })()
      expect(err).toBeInstanceOf(TagError)
      expect((err as Error).message).toContain('d1')
      expect((err as Error).message).toContain('propertyId')
    }
  })

  it('adds the tags of tags.of', () => {
    const r = rules({ tags: { of: () => ['public'], fields: ['kind'], values: () => [] } })
    expect(r.docTags({ _id: 'd', propertyId: 'P1' })).toEqual(['propertyId:P1', 'public'])
  })

  it('rejects bad tags from tags.of', () => {
    for (const bad of [[''], ['~x'], [5], ['x'.repeat(513)]]) {
      const r = rules({ tags: { of: () => bad as string[], fields: [], values: () => [] } })
      let err: unknown
      try {
        r.docTags({ _id: 'd1' })
      } catch (e) {
        err = e
      }
      expect(err).toBeInstanceOf(TagError)
      expect((err as Error).message).toContain('d1')
      expect((err as Error).message).toContain('tags.of')
    }
  })

  it('accepts a tag of exactly 512 characters', () => {
    const r = rules({ tags: { of: () => ['x'.repeat(512)], fields: [], values: () => [] } })
    expect(r.docTags({ _id: 'd' })).toEqual(['x'.repeat(512)])
  })

  it('allows the _id field', () => {
    const r = tagRules<Ctx>({ access: [{ field: '_id', values: () => [] }] })
    expect(r.docTags({ _id: 'd9' })).toEqual(['_id:d9'])
  })

  it('caps a field tag at 512 characters like a tags.of tag', () => {
    const r = tagRules<Ctx>({ access: [{ field: 'f', values: () => [] }] })
    expect(r.docTags({ _id: 'd', f: 'x'.repeat(510) })).toEqual([`f:${'x'.repeat(510)}`])
    expect(() => r.docTags({ _id: 'd1', f: 'x'.repeat(511) })).toThrow(TagError)
    expect(() => r.docTags({ _id: 'd1', f: ['ok', 'x'.repeat(511)] })).toThrow(/d1.*"f"/)
  })

  it('throws TagError when tags.of returns no array', () => {
    for (const bad of ['public', null, undefined, { 0: 'a' }]) {
      const r = rules({ tags: { of: () => bad as unknown as string[], fields: [], values: () => [] } })
      expect(() => r.docTags({ _id: 'd1' })).toThrow(TagError)
      expect(() => r.docTags({ _id: 'd1' })).toThrow(/d1.*tags\.of/)
    }
  })
})

describe('tagRules userTags', () => {
  const ctx: Ctx = { props: ['P1', 'P2'] }

  it('makes a tag of each access value with its field; takes tags.values as they are', async () => {
    const r = rules({ tags: { of: () => [], fields: [], values: () => ['public'] } })
    expect(await r.userTags(ctx)).toEqual(['propertyId:P1', 'propertyId:P2', 'public', 'tenantId:U7'])
  })

  it('never gives a user a reserved tag', async () => {
    const r = rules({ tags: { of: () => [], fields: [], values: () => ['~retag', '~x', 'public'] } })
    expect(await r.userTags({ props: ['~retag'] })).toEqual(['propertyId:~retag', 'public', 'tenantId:U7'])
  })

  it('computes once per memo, each time without', async () => {
    const values = vi.fn(() => ['a:1'])
    const r = tagRules<Ctx>({ access: [{ field: 'a', values }] })
    const memo = {}
    await r.userTags(ctx, memo)
    await r.userTags(ctx, memo)
    expect(values).toHaveBeenCalledTimes(1)
    await r.userTags(ctx, {})
    expect(values).toHaveBeenCalledTimes(2)
    await r.userTags(ctx)
    await r.userTags(ctx)
    expect(values).toHaveBeenCalledTimes(4)
  })
})

describe('tagRules creation', () => {
  it('lists the fields: rules first, then tags.fields, unique', () => {
    const r = rules({ tags: { of: () => [], fields: ['kind', 'tenantId'], values: () => [] } })
    expect(r.fields).toEqual(['propertyId', 'tenantId', 'kind'])
  })

  it('defaults version to 1', () => {
    expect(rules().version).toBe(1)
    expect(rules({ version: 3 }).version).toBe(3)
  })

  it('rejects empty rules', () => {
    expect(() => tagRules<Ctx>({})).toThrow(Error)
    expect(() => tagRules<Ctx>({ access: [] })).toThrow(Error)
  })

  it('rejects forbidden fields', () => {
    for (const field of ['', 'a.b', '$x', '_tags', '_tv', '~x']) {
      expect(() => tagRules<Ctx>({ access: [{ field, values: () => [] }] })).toThrow(Error)
      expect(() => tagRules<Ctx>({ tags: { of: () => [], fields: [field], values: () => [] } })).toThrow(Error)
    }
  })

  it('rejects a bad version', () => {
    for (const version of [0, -1, 1.5, NaN]) {
      expect(() => rules({ version })).toThrow(Error)
    }
  })
})
