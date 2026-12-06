// Shared value types, partition keys and byte accounting for the simulated
// broker. Every piece of state produced here is in-process and synthetic.

export const PARTITION_KEY_SEPARATOR = ':';

export function partitionKey(topic, partition) {
  return `${topic}${PARTITION_KEY_SEPARATOR}${partition}`;
}

export function parsePartitionKey(key) {
  if (typeof key !== 'string') {
    throw new TypeError(`Partition key must be a string, got ${String(key)}`);
  }
  const separatorIndex = key.lastIndexOf(PARTITION_KEY_SEPARATOR);
  if (separatorIndex <= 0 || separatorIndex === key.length - 1) {
    throw new Error(`Invalid partition key: ${JSON.stringify(key)}`);
  }
  const topic = key.slice(0, separatorIndex);
  const partition = Number(key.slice(separatorIndex + 1));
  if (!Number.isInteger(partition) || partition < 0) {
    throw new Error(`Invalid partition index in key: ${JSON.stringify(key)}`);
  }
  return { topic, partition };
}

export function normalizePartitionRef(ref) {
  if (typeof ref === 'string') return parsePartitionKey(ref);
  if (ref && typeof ref === 'object' && typeof ref.topic === 'string') {
    const partition = Number(ref.partition);
    if (!Number.isInteger(partition) || partition < 0) {
      throw new Error(`Invalid partition reference: ${JSON.stringify(ref)}`);
    }
    return { topic: ref.topic, partition };
  }
  throw new TypeError(`Invalid partition reference: ${JSON.stringify(ref)}`);
}

export function recordByteSize(record) {
  if (Number.isInteger(record.size) && record.size >= 0) return record.size;
  const keyBytes = record.key == null ? 0 : Buffer.byteLength(String(record.key), 'utf8');
  let valueBytes = 0;
  if (record.value != null) {
    if (Buffer.isBuffer(record.value)) valueBytes = record.value.length;
    else valueBytes = Buffer.byteLength(String(record.value), 'utf8');
  }
  // Fixed per-record header overhead (offset/length/attributes-ish fields).
  return keyBytes + valueBytes + 8;
}

export function makeRecord(offset, options = {}) {
  const { key = null, value = `record-${offset}`, size = undefined, headers = undefined } = options;
  const record = { offset, key, value };
  if (headers !== undefined) record.headers = headers;
  record.size = size ?? recordByteSize(record);
  return record;
}

export function createMutableClock(start = 0) {
  let current = start;
  return {
    now: () => current,
    advance(milliseconds) {
      if (!Number.isFinite(milliseconds)) {
        throw new TypeError('clock advance must be a finite number');
      }
      current += milliseconds;
      return current;
    },
    set(value) {
      current = value;
      return current;
    },
  };
}

export function assertPositiveInteger(value, name) {
  if (!Number.isInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive integer, got ${JSON.stringify(value)}`);
  }
  return value;
}
