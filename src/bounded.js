export class EventRing {
  constructor(capacity) {
    this.capacity = Math.max(1, capacity);
    this.buffer = new Array(this.capacity);
    this.head = 0;
    this.size = 0;
  }

  push(event) {
    if (this.size < this.capacity) {
      this.buffer[(this.head + this.size) % this.capacity] = event;
      this.size += 1;
    } else {
      this.buffer[this.head] = event;
      this.head = (this.head + 1) % this.capacity;
    }
  }

  toArray() {
    const result = [];
    for (let offset = 0; offset < this.size; offset += 1) {
      result.push(this.buffer[(this.head + offset) % this.capacity]);
    }
    return result;
  }
}

export class MinHeap {
  constructor(comparator = (left, right) => left.at - right.at) {
    this.items = [];
    this.comparator = comparator;
  }

  get size() {
    return this.items.length;
  }

  push(value) {
    const items = this.items;
    items.push(value);
    let index = items.length - 1;
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2);
      if (this.comparator(items[parent], items[index]) <= 0) break;
      [items[parent], items[index]] = [items[index], items[parent]];
      index = parent;
    }
  }

  pop() {
    const items = this.items;
    if (items.length === 0) return undefined;
    const root = items[0];
    const last = items.pop();
    if (items.length > 0) {
      items[0] = last;
      let index = 0;
      while (true) {
        const left = index * 2 + 1;
        const right = left + 1;
        let smallest = index;
        if (left < items.length && this.comparator(items[left], items[smallest]) < 0) smallest = left;
        if (right < items.length && this.comparator(items[right], items[smallest]) < 0) smallest = right;
        if (smallest === index) break;
        [items[index], items[smallest]] = [items[smallest], items[index]];
        index = smallest;
      }
    }
    return root;
  }

  peek() {
    return this.items[0];
  }
}
