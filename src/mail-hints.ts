type Hint = { only?: string };

/** One platform mailbox per Session lease. A notice during a reservation must survive its completion. */
export class MailHints {
    private pending?: Hint;
    private idle = false;

    mark(only?: string | null) {
        // A snapshot racing another notice cannot narrow what that notice covered.
        this.pending = !this.pending && only ? { only } : {};
        this.idle = true;
    }

    get current() { return this.pending; }

    clear(observed: Hint) {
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
