import { describe, expect, it } from 'vitest'
import { decode, encode } from '../src/wire'

describe('wire', () => {
  it('round-trips dates at any depth', () => {
    const v = { a: new Date(1700000000000), b: [{ c: new Date(0) }], d: 'x', e: null }
    expect(decode(encode(v))).toEqual(v)
  })
  it('leaves a user object with a $date key and siblings alone', () => {
    const v = { $date: 1, other: 2 }
    expect(decode(encode(v))).toEqual(v)
  })
})
