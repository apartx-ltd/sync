import { describe, expect, it } from 'vitest'
import { SyncRejected } from '../src/protocol'
import { isServerError, missingHint } from '../src/server-mongo/merge'
import { rejection } from '../src/server-mongo/mongo-source'

/** An error from "another copy" of the driver: not an instance of our MongoServerError, only the same name. */
function foreign(message: string, code: number, labels: string[] = []): Error {
  const e = Object.assign(new Error(message), { name: 'MongoServerError', code })
  return Object.assign(e, { hasErrorLabel: (l: string) => labels.includes(l) })
}

describe('server errors from another copy of the driver', () => {
  it('isServerError matches by name', () => {
    expect(isServerError(foreign('x', 1))).toBe(true)
    expect(isServerError(new Error('x'))).toBe(false)
    expect(isServerError('MongoServerError')).toBe(false)
  })

  it('missingHint recognises a bad hint', () => {
    expect(missingHint(foreign('hint provided does not correspond to an existing index', 2))).toBe(true)
    expect(missingHint(foreign('bad value', 2))).toBe(false)
    expect(missingHint(foreign('hint', 11000))).toBe(false)
  })

  it('rejection turns a duplicate key into bad_request', () => {
    const out = rejection(foreign('E11000 duplicate key', 11000))
    expect(out).toBeInstanceOf(SyncRejected)
    expect((out as SyncRejected).reason.code).toBe('bad_request')
  })

  it('rejection keeps transient errors and plain errors as they are', () => {
    const transient = foreign('stepdown', 189)
    expect(rejection(transient)).toBe(transient)
    const labelled = foreign('retry me', 1, ['RetryableWriteError'])
    expect(rejection(labelled)).toBe(labelled)
    const plain = new Error('network')
    expect(rejection(plain)).toBe(plain)
  })
})
