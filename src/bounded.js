// Fixed-capacity collections for diagnostic/session state.
//
// The fetch path must not grow unbounded during a long-running consumer.
// `BoundedArray` keeps the familiar array surface used by the validator and
// tests while evicting the oldest retained entry once the configured cap is
// reached. Authoritative cursors and broker logs remain separate.

export function assertPositiveCapacity(capacity, name = 'capacity') {
  if (!Number.isInteger(capacity) || capacity <= 0) {
    throw new RangeError(`${name} must be a positive integer, got ${JSON.stringify(capacity)}`);
  }
  return capacity;
}

export class BoundedArray extends Array {
  constructor(capacity = 1024, items = []) {
    super();
    this.capacity = assertPositiveCapacity(capacity);
    this.totalPushed = 0;
    for (const item of items) super.push(item);
    this._trimToCapacity();
  }

  static get [Symbol.species]() {
    return Array;
  }

  push(...items) {
    for (const item of items) {
      super.push(item);
      this.totalPushed += 1;
    }
    this._trimToCapacity();
    return this.length;
  }

  _trimToCapacity() {
    while (this.length > this.capacity) this.shift();
  }

  clear() {
    this.length = 0;
    this.totalPushed = 0;
    return this;
  }

  toArray() {
    return [...this];
  }
}

export function boundedArray(capacity, items = []) {
  return new BoundedArray(capacity, items);
}
