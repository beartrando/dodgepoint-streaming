import * as engineProto from "../../../contracts/proto/engine";
import GrpcStreamService from "../../../infrastructure/grpc-stream/service";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";

/**
 * Потеря соединения с клиентом → engine BattleDisconnect.
 * Участник остаётся в бою без управления; выход из боя — только явный leave.
 */
export class BattleDisconnectUseCase {
    constructor(
        private readonly grpcStreamService: GrpcStreamService<engineProto.BattleRequest>,
    ) {
    }

    async execute(
        profileId: ProfileId,
        battleId: BattleId,
    ): Promise<void> {
        const grpcRequest = engineProto.BattleRequest.create({
            disconnect: engineProto.BattleDisconnect.create({
                battleId: battleId.value,
                profileId: profileId.value,
            }),
        });

        this.grpcStreamService.stream.write(grpcRequest);
    }
}

export default BattleDisconnectUseCase;
