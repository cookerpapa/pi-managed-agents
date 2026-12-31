export class ControlError extends Error {
    readonly status: number;
    constructor(status: number) {
        super("Request refused");
        this.status = status;
    }
}

export function uuid(value: unknown): string {
    if (typeof value !== "string" || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value))
        throw new ControlError(400);
    return value.toLowerCase();
}
