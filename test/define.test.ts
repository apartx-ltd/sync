import { describe, expect, it } from 'vitest'
import { defineMutation, SyncError, SyncRejected } from '../src'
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
