export class Journal {
  constructor() {
    this.events = [];
    this.seq = 0;
  }

  append(event) {
    const record = { seq: (this.seq += 1), ...event };
    this.events.push(record);
    return record;
  }
}
