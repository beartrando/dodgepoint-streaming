import * as streamingProto from "../../../contracts/proto/streaming";
import * as engineProto from "../../../contracts/proto/engine";
import GrpcStreamService from "../../../infrastructure/grpc-stream/service";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";

/**
 * Управляющий пакет клиента → engine. profileId берётся из авторизации сокета,
 * намерение передаётся как есть: результат рассчитывает engine.
 */
export class BattleMoveUseCase {
    constructor(
        private readonly grpcStreamService: GrpcStreamService<engineProto.BattleRequest>,
    ) {
    }

    async execute(
        profileId: ProfileId,
        payload: streamingProto.BattleMove,
    ): Promise<void> {
        const grpcRequest = engineProto.BattleRequest.create({
            move: engineProto.BattleMove.create({
                battleId: payload.battleId,
                profileId: profileId.value,
                intent: payload.intent,
                seq: payload.seq,
            }),
        });

        this.grpcStreamService.stream.write(grpcRequest);
    }
}

export default BattleMoveUseCase;
