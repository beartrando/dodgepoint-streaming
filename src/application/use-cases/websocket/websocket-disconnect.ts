import {WebSocket} from "ws";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleDisconnectUseCase from "../battle/battle-disconnect";
import {TimerService} from "@shared/timer";

/**
 * Закрытие сокета: по каждому баттлу сокета в engine уходит BattleDisconnect,
 * сокет снимается с регистрации.
 */
export class WebsocketDisconnectUseCase {
    constructor(
        private readonly battleWebsocketsRegistry: BattleWebsocketsRegistry,
        private readonly battleDisconnectUseCase: BattleDisconnectUseCase,
        private readonly timerService: TimerService<WebSocket, WebSocket>,
    ) {
    }

    async execute(ws: WebSocket): Promise<void> {
        const context = this.battleWebsocketsRegistry.getSocketContext(ws);

        if (!context) {
            return;
        }

        try {
            await Promise.allSettled(
                [...context.battleIds].map(battleId => this.battleDisconnectUseCase.execute(context.profileId, battleId))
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
