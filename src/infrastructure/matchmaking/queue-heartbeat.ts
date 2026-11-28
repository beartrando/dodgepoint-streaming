import logger from "@shared/logger";
import * as matchmakingProto from "../../contracts/proto/matchmaking";
import MatchmakingClient from "../grpc/clients/matchmaking.client";
import BattleWebsocketsRegistry from "../websocket/registers/battle-websockets.registry";

/**
 * Heartbeat очереди matchmaking: раз в interval секунд сообщает, какие игроки
 * на связи и в каких битвах. Набирающиеся битвы без heartbeat matchmaking
 * считает брошенными (MATCHMAKING_QUEUE_TTL). Запуски не перекрываются.
 */
export class QueueHeartbeat {
    private timer: NodeJS.Timeout | null = null;
    private running = false;

    constructor(
        private readonly registry: BattleWebsocketsRegistry,
        private readonly matchmakingClient: MatchmakingClient,
        /** Интервал, с. */
        private readonly interval: number,
    ) {
        if (!(interval > 0)) {
            throw new Error("Matchmaking queue heartbeat interval must be positive");
        }
    }

    start(): void {
        if (this.timer) {
            return;
        }

        this.timer = setInterval(() => void this.beat(), this.interval * 1000);
    }

    stop(): void {
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = null;
        }
    }

    private async beat(): Promise<void> {
        if (this.running) {
            return;
        }

        this.running = true;

        try {
            const presences = this.registry.presences();

            if (presences.length) {
                await this.matchmakingClient.touch(matchmakingProto.BattleTouchRequest.create({
                    presences: presences.map(p => ({battleId: p.battleId.value, profileId: p.profileId.value})),
                }));
            }
        } catch (err) {
            logger.error({err}, "matchmaking queue heartbeat failed");
        } finally {
            this.running = false;
        }
    }
}

export default QueueHeartbeat;
