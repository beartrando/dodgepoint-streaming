import {WebSocket} from "ws";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";

type PendingStart = { ws: WebSocket; at: number };

/**
 * BattleStart, отправленные в engine и ещё не получившие ответа: по ответу
 * engine (BattleStartResult) находится сокет, который подключается к битве.
 * Неотвеченные дольше ttl забываются — клиент всё равно повторит start.
 */
export class BattleStartRegistry {
    private readonly pending = new Map<string, PendingStart[]>();

    constructor(
        private readonly ttlMs: number = 10_000,
    ) {
    }

    add(ws: WebSocket, profileId: ProfileId, battleId: BattleId, now: number = Date.now()): void {
        this.prune(now);

        const key = BattleStartRegistry.key(profileId.value, battleId.value);
        const entries = (this.pending.get(key) ?? []).filter(entry => entry.ws !== ws);

        entries.push({ws, at: now});
        this.pending.set(key, entries);
    }

    /** Сокеты, ждущие ответа на start игрока в битве; ожидание снимается. */
    take(profileId: string, battleId: string): WebSocket[] {
        const key = BattleStartRegistry.key(profileId, battleId);
        const entries = this.pending.get(key) ?? [];

        this.pending.delete(key);

        return entries.map(entry => entry.ws);
    }

    /** Сокет закрыт — его ожидания не нужны. */
    drop(ws: WebSocket): void {
        for (const [key, entries] of this.pending) {
            const rest = entries.filter(entry => entry.ws !== ws);

            if (rest.length) {
                this.pending.set(key, rest);
            } else {
                this.pending.delete(key);
            }
        }
    }

    size(): number {
        return this.pending.size;
    }

    private prune(now: number): void {
        for (const [key, entries] of this.pending) {
            const rest = entries.filter(entry => now - entry.at < this.ttlMs);

            if (rest.length) {
                this.pending.set(key, rest);
            } else {
                this.pending.delete(key);
            }
        }
    }

    private static key(profileId: string, battleId: string): string {
        return `${profileId}:${battleId}`;
    }
}

export default BattleStartRegistry;
