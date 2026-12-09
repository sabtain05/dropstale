function serializeValue(value: unknown, seen: WeakSet<object>): string {
  if (value === null) {
    return 'null';
  }
  if (typeof value === 'undefined') {
    return 'undefined';
  }
  if (typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (typeof value === 'number') {
    if (Number.isNaN(value)) {
      return 'NaN';
    }
    if (!Number.isFinite(value)) {
      return value > 0 ? 'Infinity' : '-Infinity';
    }
    return Object.is(value, -0) ? '-0' : String(value);
  }
  if (typeof value === 'boolean') {
    return value ? 'true' : 'false';
  }
  if (typeof value === 'bigint') {
    return `${String(value)}n`;
  }
  if (typeof value === 'symbol') {
    return `Symbol(${String(value.description ?? '')})`;
  }
  if (typeof value === 'function') {
    return `[Function:${value.name || 'anonymous'}]`;
  }

  const obj = value as object;
  if (seen.has(obj)) {
    return '[Circular]';
  }
  seen.add(obj);

  try {
    if (obj instanceof Date) {
      return `Date(${Number.isNaN(obj.getTime()) ? 'Invalid' : obj.toISOString()})`;
    }
    if (obj instanceof RegExp) {
      return `RegExp(${obj.toString()})`;
    }
    if (obj instanceof URL) {
      return `URL(${obj.href})`;
    }
    if (obj instanceof URLSearchParams) {
      const entries: Array<[string, string]> = [];
      obj.forEach((v, k) => {
        entries.push([k, v]);
      });
      entries.sort(([a], [b]) => a.localeCompare(b));
      return `URLSearchParams(${entries.map(([k, v]) => `${JSON.stringify(k)}=${JSON.stringify(v)}`).join('&')})`;
    }
    if (Array.isArray(obj)) {
      return `[${obj.map((item) => serializeValue(item, seen)).join(',')}]`;
    }
    if (obj instanceof Set) {
      const items = Array.from(obj.values())
        .map((item) => serializeValue(item, seen))
        .sort();
      return `Set(${items.join(',')})`;
    }
    if (obj instanceof Map) {
      const entries = Array.from(obj.entries())
        .map(([k, v]) => `${serializeValue(k, seen)}=>${serializeValue(v, seen)}`)
        .sort();
      return `Map(${entries.join(',')})`;
    }

    const record = obj as Record<string, unknown>;
    const keys = Object.keys(record).sort();
    const pairs: string[] = [];
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i];
      const v = record[k];
      if (v !== undefined) {
        pairs.push(`${JSON.stringify(k)}:${serializeValue(v, seen)}`);
      }
    }
    return `{${pairs.join(',')}}`;
  } finally {
    seen.delete(obj);
  }
}

export function stableSerialize(payload: unknown): string {
  return serializeValue(payload, new WeakSet<object>());
}
