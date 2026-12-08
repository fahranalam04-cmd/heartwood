// The page's side of the worker protocol (worker.js): one promise per request.
export class Engine {
  constructor() {
    this.worker = new Worker(new URL("./worker.js", import.meta.url));
    this.seq = 0;
    this.waiting = new Map();
    this.onprogress = () => {};
    this.onfatal = () => {};
    this.worker.onmessage = (e) => {
      const m = e.data;
      if (m.type === "progress") return this.onprogress(m);
      const w = this.waiting.get(m.id);
      if (!w) return;
      this.waiting.delete(m.id);
      m.ok ? w.resolve(m.r) : w.reject(new Error(m.error));
    };
    this.worker.onerror = (e) => {
      e.preventDefault();
      this.onfatal(new Error(e.message || "the simulator's worker failed"));
    };
  }
  call(type, args = {}) {
    return new Promise((resolve, reject) => {
      const id = ++this.seq;
      this.waiting.set(id, { resolve, reject });
      this.worker.postMessage({ id, type, ...args });
    });
  }
  get busy() { return this.waiting.size > 0; }
}
