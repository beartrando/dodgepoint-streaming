import {WebSocket} from "ws";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleDisconnectUseCase from "../battle/battle-disconnect";
import {TimerService} from "@shared/timer";
import * as matchmakingProto from "../../../contracts/proto/matchmaking";
import MatchmakingClient from "../../../infrastructure/grpc/clients/matchmaking.client";

/**
 * Закрытие сокета: по каждому баттлу сокета в engine уходит BattleDisconnect,
 * а в matchmaking — Leave (если игрок ещё ждал старта, он уходит из очереди);
 * сокет снимается с регистрации.
 */
export class WebsocketDisconnectUseCase {
    constructor(
        private readonly battleWebsocketsRegistry: BattleWebsocketsRegistry,
        private readonly battleDisconnectUseCase: BattleDisconnectUseCase,
        private readonly timerService: TimerService<WebSocket, WebSocket>,
        private readonly matchmakingClient: MatchmakingClient,
    ) {
    }

    async execute(ws: WebSocket): Promise<void> {
        const context = this.battleWebsocketsRegistry.getSocketContext(ws);

        if (!context) {
            return;
        }

        try {
            await Promise.allSettled(
                [...context.battleIds].flatMap(battleId => [
                    this.battleDisconnectUseCase.execute(context.profileId, battleId),
                    this.matchmakingClient.leave(matchmakingProto.BattleLeaveRequest.create({
                        battleId: battleId.value,
                        profileId: context.profileId.value,
                    })),
                ])
            );
        } finally {
            this.timerService.stop(ws);
            this.battleWebsocketsRegistry.unregisterSocket(ws);

            if (ws.readyState === WebSocket.OPEN) {
                ws.close();
            }
        }
    }
}

export default WebsocketDisconnectUseCase;
