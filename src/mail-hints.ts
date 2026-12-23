/** One platform mailbox per Session lease. A notice during a reservation must survive its completion. */
export class MailHints {
    private pending?: symbol;
    private idle = false;

    mark() {
        this.pending = Symbol();
        this.idle = true;
    }

    get current() { return this.pending; }

    clear(observed: symbol) {
        if (this.pending === observed) {
            this.pending = undefined;
            this.idle = false;
        }
    }

    recheck() {
        if (this.pending) this.idle = true;
    }

    takeIdleCheck() {
        const ready = this.idle;
        this.idle = false;
        return ready;
    }
}
