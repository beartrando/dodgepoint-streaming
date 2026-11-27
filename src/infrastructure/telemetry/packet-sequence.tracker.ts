/** Что известно о пакете по сравнению с предыдущим пакетом того же потока. */
export type PacketObservation = {
    /** Сколько номеров пропущено между предыдущим и этим пакетом. */
    missed: number;
    /** Номер не больше предыдущего: поток начался заново (переподключение) или пакеты переставлены. */
    reset: boolean;
    /** Интервал с предыдущим пакетом, мс; null — первый пакет или пауза дольше maxIntervalMs. */
    intervalMs: number | null;
};

type Entry = { seq: number; at: number };

/**
 * Следит за нумерованными пакетами по потокам (ключ — например, битва + участник):
 * считает пропуски номеров и интервалы прихода. Номер 0 означает «не нумерован» —
 * для него считается только интервал. Потоки, не дававшие пакетов дольше ttlMs,
 * забываются.
 */
export class PacketSequenceTracker {
    private readonly entries = new Map<string, Entry>();
    private lastSweepAt = 0;

    constructor(
        private readonly maxIntervalMs = 1000,
        private readonly ttlMs = 60_000,
    ) {
    }

    observe(key: string, seq: number, nowMs: number): PacketObservation {
        this.sweep(nowMs);

        const prev = this.entries.get(key);
        const numbered = seq > 0 && (prev?.seq ?? 0) > 0;

        this.entries.set(key, {seq: seq > 0 ? seq : prev?.seq ?? 0, at: nowMs});

        if (!prev) {
            return {missed: 0, reset: false, intervalMs: null};
        }

        const interval = nowMs - prev.at;

        return {
            missed: numbered && seq > prev.seq + 1 ? seq - prev.seq - 1 : 0,
            reset: numbered && seq <= prev.seq,
            intervalMs: interval <= this.maxIntervalMs ? interval : null,
        };
    }

    forget(key: string): void {
        this.entries.delete(key);
    }

    get size(): number {
        return this.entries.size;
    }

    private sweep(nowMs: number): void {
        if (nowMs - this.lastSweepAt < this.ttlMs) {
            return;
        }

        this.lastSweepAt = nowMs;

        for (const [key, entry] of this.entries) {
            if (nowMs - entry.at > this.ttlMs) {
                this.entries.delete(key);
            }
        }
    }
}

export default PacketSequenceTracker;
