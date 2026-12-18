import {WebSocket} from "ws";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";
import * as streamingProto from "../../../contracts/proto/streaming";
import * as engineProto from "../../../contracts/proto/engine";
import GrpcStreamService from "../../../infrastructure/grpc-stream/service";
import BattleStartRegistry from "../../../infrastructure/websocket/registers/battle-start.registry";

/**
 * Подключение к битве (BattleStart): запрос уходит в engine, сокет ждёт ответа.
 * Принят — сокет подписывается на снимки (BattleStartResultUseCase).
 */
export class BattleStartUseCase {
    constructor(
        private readonly grpcStreamService: GrpcStreamService<engineProto.BattleRequest>,
        private readonly battleStartRegistry: BattleStartRegistry,
    ) {
    }

    async execute(
        ws: WebSocket,
        profileId: ProfileId,
        payload: streamingProto.BattleStart,
    ): Promise<void> {
        if (!payload.battleId) {
            return;
        }

        this.battleStartRegistry.add(ws, profileId, new BattleId(payload.battleId));

        this.grpcStreamService.stream.write(engineProto.BattleRequest.create({
            start: engineProto.BattleStart.create({
                battleId: payload.battleId,
                profileId: profileId.value,
                type: payload.type,
            }),
        }));
    }
}

export default BattleStartUseCase;
