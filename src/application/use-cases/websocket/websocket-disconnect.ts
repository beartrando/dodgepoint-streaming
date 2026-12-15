import {WebSocket} from "ws";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleDisconnectUseCase from "../battle/battle-disconnect";
import {TimerService} from "@shared/timer";
import BattleStartRegistry from "../../../infrastructure/websocket/registers/battle-start.registry";

/**
 * Закрытие сокета: по каждому баттлу сокета в engine уходит BattleDisconnect,
 * неотвеченные BattleStart забываются, сокет снимается с регистрации.
 * Один раз на сокет (TASK-52): у ws на разрыв приходят и error, и close — сокет снимается
 * с регистрации сразу, повторный вызов ничего не шлёт. Если у игрока в битве есть другой
 * живой сокет (переподключился, старый закрылся позже), BattleDisconnect не нужен.
 * Очередь matchmaking здесь не трогается: её heartbeat — опрос initBattle по HTTP.
 */
export class WebsocketDisconnectUseCase {
    constructor(
        private readonly battleWebsocketsRegistry: BattleWebsocketsRegistry,
        private readonly battleDisconnectUseCase: BattleDisconnectUseCase,
        private readonly timerService: TimerService<WebSocket, WebSocket>,
        private readonly battleStartRegistry: BattleStartRegistry,
    ) {
    }

    async execute(ws: WebSocket): Promise<void> {
        const context = this.battleWebsocketsRegistry.getSocketContext(ws);

        if (!context) {
            return;
        }

        const {profileId} = context;
        const battleIds = [...context.battleIds];

        this.battleStartRegistry.drop(ws);
        this.timerService.stop(ws);
        this.battleWebsocketsRegistry.unregisterSocket(ws);

        if (ws.readyState === WebSocket.OPEN) {
            ws.close();
        }

        await Promise.allSettled(
            battleIds
                .filter(battleId => !this.battleWebsocketsRegistry.hasProfileBattleSocket(profileId, battleId, ws))
                .map(battleId => this.battleDisconnectUseCase.execute(profileId, battleId)),
        );
    }
}

export default WebsocketDisconnectUseCase;
