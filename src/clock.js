export class VirtualClock {
  constructor(startMs = 0) {
    this.nowMsValue = startMs;
    this.heap = [];
    this.nextId = 1;
    this.cancelled = new Set();
    this.processedEvents = 0;
  }

  nowMs() {
    return this.nowMsValue;
  }

  schedule(delayMs, callback) {
    const delay = Number.isFinite(delayMs) ? Math.max(0, delayMs) : 0;
    const id = this.nextId++;
    const event = { id, at: this.nowMsValue + delay, callback };
    this.#push(event);
    return id;
  }

  cancel(id) {
    if (id === null || id === undefined) return;
    this.cancelled.add(id);
  }

  runUntil(targetMs) {
    const target = Math.max(this.nowMsValue, targetMs);
    while (this.heap.length > 0) {
      const event = this.heap[0];
      if (event.at > target) break;
      this.#pop();
      if (this.cancelled.has(event.id)) {
        this.cancelled.delete(event.id);
        continue;
      }
      this.nowMsValue = event.at;
      event.callback();
      this.processedEvents += 1;
      if (this.processedEvents > 2_000_000) {
        throw new Error("virtual clock event budget exhausted");
      }
    }
    this.nowMsValue = target;
  }

  advance(ms) {
    this.runUntil(this.nowMsValue + Math.max(0, ms));
  }

  pendingCount() {
    return this.heap.length;
  }

  clear() {
    this.heap.length = 0;
    this.cancelled.clear();
  }

  #push(event) {
    const heap = this.heap;
    heap.push(event);
    let index = heap.length - 1;
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2);
      if (this.#compare(heap[parent], heap[index]) <= 0) break;
      [heap[parent], heap[index]] = [heap[index], heap[parent]];
      index = parent;
    }
  }

  #pop() {
    const heap = this.heap;
    const root = heap[0];
    const last = heap.pop();
    if (heap.length > 0) {
      heap[0] = last;
      let index = 0;
      while (true) {
        const left = index * 2 + 1;
        const right = left + 1;
        let smallest = index;
        if (left < heap.length && this.#compare(heap[left], heap[smallest]) < 0) smallest = left;
        if (right < heap.length && this.#compare(heap[right], heap[smallest]) < 0) smallest = right;
        if (smallest === index) break;
        [heap[index], heap[smallest]] = [heap[smallest], heap[index]];
        index = smallest;
      }
    }
    return root;
  }

  #compare(left, right) {
    if (left.at !== right.at) return left.at - right.at;
    return left.id - right.id;
  }
}
