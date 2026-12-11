/** JSON codec in which `Date` travels as `{ "$date": <ms> }`. */
export function encode(value: unknown): string {
  return JSON.stringify(value, function (this: Record<string, unknown>, key: string, v: unknown) {
    // JSON.stringify calls Date#toJSON before the replacer, so read the raw value.
    const raw = this[key]
    if (raw instanceof Date) return { $date: raw.getTime() }
    return v
  })
}

export function decode(text: string): unknown {
  return JSON.parse(text, (_key, v: unknown) => {
    if (v === null || typeof v !== 'object' || Array.isArray(v)) return v
    const keys = Object.keys(v)
    if (keys.length !== 1 || keys[0] !== '$date') return v
    const ms = (v as { $date: unknown }).$date
    return typeof ms === 'number' ? new Date(ms) : v
  })
}
