import * as engineProto from "../../../contracts/proto/engine";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";
import BattleStartRegistry from "../../../infrastructure/websocket/registers/battle-start.registry";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleWebsocketSender from "../../../infrastructure/websocket/senders/battle-websocket.sender";

/**
 * Ответ engine на BattleStart. Принят — сокет подписывается на снимки битвы;
 * в любом случае клиент получает BattleStartResult (отказ — повторить через секунду).
 */
export class BattleStartResultUseCase {
    constructor(
        private readonly battleStartRegistry: BattleStartRegistry,
        private readonly battleWebsocketsRegistry: BattleWebsocketsRegistry,
        private readonly battleWebsocketSender: BattleWebsocketSender,
    ) {
    }

    execute(result: engineProto.BattleStartResult): void {
        const sockets = this.battleStartRegistry.take(result.profileId, result.battleId);

        for (const ws of sockets) {
            if (result.accepted) {
                this.battleWebsocketsRegistry.subscribeBattle(ws, new BattleId(result.battleId));
            }

            this.battleWebsocketSender.sendStartResult(ws, result.battleId, result.accepted);
        }
    }
}

export default BattleStartResultUseCase;
