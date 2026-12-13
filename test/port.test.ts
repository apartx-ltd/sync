import { describe, expect, it } from 'vitest'
import { memoryPorts, rpc, type Rpc } from '../src/worker/port'
import { SyncError, SyncRejected } from '../src/protocol'

// Tests inspect rejection values freely, so `call` resolves to any here.
type TestRpc = Omit<Rpc, 'call'> & { call(method: string, args?: unknown, o?: { timeout?: number }): Promise<any> }
const pair = (o?: Parameters<typeof memoryPorts>[0]) => {
  const p = memoryPorts(o)
  return { ...p, a: rpc(p.a) as TestRpc, b: rpc(p.b) as TestRpc }
}

describe('rpc over memoryPorts', () => {
  it('returns the value', async () => {
    const { a, b } = pair()
    b.serve({ add: ({ x, y }: { x: number; y: number }) => x + y, later: async () => 'ok' })
    expect(await a.call('add', { x: 1, y: 2 })).toBe(3)
    expect(await a.call('later')).toBe('ok')
  })

  it('restores SyncError and SyncRejected, maps others to internal', async () => {
    const { a, b } = pair()
    b.serve({
      busy: () => {
        throw new SyncError('busy', 'x')
      },
      rejected: () => {
        throw new SyncRejected({ code: 'nope', message: 'm' })
      },
      plain: () => {
        throw new TypeError('boom')
      },
      weird: () => {
        throw 'str'
      },
    })
    const e1 = await a.call('busy').catch((e) => e)
    expect(e1).toBeInstanceOf(SyncError)
    expect(e1.code).toBe('busy')
    expect(e1.message).toBe('x')
    const e2 = await a.call('rejected').catch((e) => e)
    expect(e2).toBeInstanceOf(SyncRejected)
    expect(e2.reason).toEqual({ code: 'nope', message: 'm' })
    const e3 = await a.call('plain').catch((e) => e)
    expect(e3).toBeInstanceOf(SyncError)
    expect([e3.code, e3.message]).toEqual(['internal', 'boom'])
    const e4 = await a.call('weird').catch((e) => e)
    expect([e4.code, e4.message]).toEqual(['internal', 'str'])
  })

  it('unknown method answers bad_request', async () => {
    const { a, b } = pair()
    b.serve({})
    expect((await a.call('toString').catch((e) => e)).code).toBe('bad_request')
    expect((await a.call('missing').catch((e) => e)).code).toBe('bad_request')
  })

  it('uncloneable argument rejects bad_request and the port keeps working', async () => {
    const { a, b } = pair()
    b.serve({ echo: (x: unknown) => x })
    const e = await a.call('echo', { f() {} }).catch((e) => e)
    expect(e).toBeInstanceOf(SyncError)
    expect(e.code).toBe('bad_request')
    expect(await a.call('echo', 5)).toBe(5)
  })

  it('uncloneable result comes back as internal', async () => {
    const { a, b } = pair()
    b.serve({ bad: () => ({ f() {} }) })
    expect((await a.call('bad').catch((e) => e)).code).toBe('internal')
  })

  it('times out with internal and ignores a late answer', async () => {
    // Tap side a's inbox: re-deliver every answer once more, so each late reply also arrives twice.
    const raw = memoryPorts()
    const ra = rpc(raw.a) as TestRpc
    const rb = rpc(raw.b) as TestRpc
    let echoed = 0
    raw.a.listen((m) => {
      if ((m as { t?: string }).t === 'ok' && echoed++ === 0) raw.b.post(m)
    })
    rb.serve({
      slow: async () => {
        await new Promise((r) => setTimeout(r, 40))
        return 'late'
      },
      fast: () => 'fresh',
    })
    const e = await ra.call('slow', undefined, { timeout: 10 }).catch((e) => e)
    expect(e.code).toBe('internal')
    await new Promise((r) => setTimeout(r, 80)) // the late reply and its duplicate have arrived
    expect(echoed).toBe(2) // the original late reply plus the duplicate, both seen by the tap
    expect(await ra.call('fast')).toBe('fresh')
  })

  it('a throwing listener does not stop the others', async () => {
    const { a, b } = pair()
    const got: number[] = []
    b.on('ev', () => {
      throw new Error('bad listener')
    })
    b.on('ev', (p) => got.push(p))
    a.emit('ev', 7)
    await new Promise((r) => setTimeout(r, 5))
    expect(got).toEqual([7])
  })

  it('kill rejects pending and later calls with closed', async () => {
    const { a, b, kill } = pair()
    b.serve({ hang: () => new Promise(() => {}) })
    const pending = a.call('hang').catch((e) => e)
    await Promise.resolve()
    kill('b')
    expect((await pending).code).toBe('closed')
    expect((await a.call('hang').catch((e) => e)).code).toBe('closed')
  })

  it('close rejects pending, later calls and stops listeners', async () => {
    const { a, b } = pair()
    b.serve({ hang: () => new Promise(() => {}) })
    let n = 0
    b.on('x', () => n++)
    const pending = a.call('hang').catch((e) => e)
    a.close()
    expect((await pending).code).toBe('closed')
    expect((await a.call('hang').catch((e) => e)).code).toBe('closed')
    a.emit('x')
    await new Promise((r) => setTimeout(r, 5))
    expect(n).toBe(0)
  })

  it('100 calls answer in send order', async () => {
    const { a, b } = pair()
    const seen: number[] = []
    b.serve({ n: (i: number) => (seen.push(i), i) })
    const out = await Promise.all(Array.from({ length: 100 }, (_, i) => a.call('n', i)))
    expect(out).toEqual(Array.from({ length: 100 }, (_, i) => i))
    expect(seen).toEqual(out)
  })

  it('emit/on delivers a copy and unsubscribes', async () => {
    const { a, b } = pair()
    const payload = { list: [1] }
    const got: { list: number[] }[] = []
    const off = b.on('ev', (p) => {
      p.list.push(2)
      got.push(p)
    })
    a.emit('ev', payload)
    await new Promise((r) => setTimeout(r, 5))
    expect(got).toHaveLength(1)
    expect(payload.list).toEqual([1])
    off()
    a.emit('ev', payload)
    await new Promise((r) => setTimeout(r, 5))
    expect(got).toHaveLength(1)
  })

  it('fault receives the message and the sending side', async () => {
    const seen: string[] = []
    const { a, b } = pair({ fault: (m, from) => (seen.push(from), 'deliver') })
    b.serve({ f: () => 1 })
    await a.call('f')
    expect(seen).toEqual(['a', 'b'])
  })
})
