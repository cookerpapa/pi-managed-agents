// The trusted Pi harness shares a process across slots. Only actual execution
// exit releases a slot. A wedged cancellation retires the process as a unit.
export class WorkerDrain {
  #jobs = new Map();
  #quarantined = false;
  #deadline;

  constructor({ abortGraceMs, drainMs, quarantine, terminate }) {
    Object.assign(this, { abortGraceMs, drainMs, quarantine, terminate });
  }
  track(id, signal) {
    const job = { stuck: false, timer: undefined };
    this.#jobs.set(id, job);
    const aborted = () => {
      job.timer = setTimeout(() => {
        job.stuck = true;
        if (!this.#quarantined) {
          this.#quarantined = true;
          this.quarantine();
          this.#deadline = setTimeout(() => this.#retire(), this.drainMs);
        }
        this.#check();
      }, this.abortGraceMs);
    };
    if (signal.aborted) aborted();
    else signal.addEventListener("abort", aborted, { once: true });
    return () => {
      signal.removeEventListener("abort", aborted);
      clearTimeout(job.timer);
      this.#jobs.delete(id);
      this.#check();
    };
  }
  #check() {
    if (this.#quarantined && ![...this.#jobs.values()].some((j) => !j.stuck)) this.#retire();
  }
  #retire() {
    if (!this.#quarantined) return;
    this.#quarantined = false;
    clearTimeout(this.#deadline);
    this.terminate();
  }
}
