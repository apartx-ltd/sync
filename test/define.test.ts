import { describe, expect, expectTypeOf, it } from 'vitest'
import { defineMutation, SyncError, SyncRejected, type Sync } from '../src'
import { SyncRejected as ServerSyncRejected } from '../src/server'

describe('defineMutation', () => {
  it('returns the same object', () => {
    const def = { name: 'notes/archive', online: true as const }
    expect(defineMutation(def)).toBe(def)
  })

  it('accepts nested names', () => {
    expect(defineMutation({ name: 'a/b/c' }).name).toBe('a/b/c')
  })

  it.each(['', 'has space', 'notes/insert', 'notes/update', 'notes/remove', 'a/b/remove'])(
    'rejects the name %j',
    (name) => {
      expect(() => defineMutation({ name })).toThrowError(SyncError)
      try {
        defineMutation({ name })
      } catch (e) {
        expect((e as SyncError).code).toBe('bad_request')
      }
    },
  )
})

describe('mutate types', () => {
  it('an online mutation resolves with { seq, result }, a queued one with its seq', () => {
    const mutations = {
      share: defineMutation<{ id: string }, { url: string }>({ name: 'notes/share', online: true }),
      archive: defineMutation<{ id: string }>({ name: 'notes/archive' }),
    }
    type S = Sync<{}, typeof mutations>
    expectTypeOf<ReturnType<S['mutate']['share']>>().toEqualTypeOf<Promise<{ seq: number; result: { url: string } }>>()
    expectTypeOf<Parameters<S['mutate']['share']>>().toEqualTypeOf<[{ id: string }]>()
    expectTypeOf<ReturnType<S['mutate']['archive']>>().toEqualTypeOf<Promise<number>>()
    expectTypeOf<Parameters<S['mutate']['archive']>>().toEqualTypeOf<[{ id: string }]>()
  })
})

describe('SyncRejected', () => {
  it('carries the reason', () => {
    const err = new SyncRejected({ code: 'x', message: 'y' })
    expect(err).toBeInstanceOf(Error)
    expect(err.name).toBe('SyncRejected')
    expect(err.reason).toEqual({ code: 'x', message: 'y' })
    expect(err.message).toBe('y')
  })

  it('is exported from the server entry too', () => {
    expect(ServerSyncRejected).toBe(SyncRejected)
  })
})
