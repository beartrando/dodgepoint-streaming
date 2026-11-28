import * as grpc from "@grpc/grpc-js";

import * as matchmakingProto from "../../../contracts/proto/matchmaking";
import * as battleProto from "../../../contracts/proto/battle";

import {GrpcClientManager} from "@shared/grpc-client-manager";
import logger from "@shared/logger";
import {type MessageLogger} from "@shared/persistent-logger";
import {MATCHMAKING_INIT_PATH} from "../../persistent-logger/stream-constants";

export class MatchmakingClient {
    private readonly manager: GrpcClientManager<matchmakingProto.MatchmakingClient>;

    constructor(
        private readonly url: string,
        private readonly messageLogger?: MessageLogger,
    ) {
        this.manager = new GrpcClientManager(
            () => new matchmakingProto.MatchmakingClient(this.url, grpc.credentials.createInsecure()),
        );
    }

    async init(
        request: matchmakingProto.BattleInitRequest,
        metadata: grpc.Metadata,
    ): Promise<battleProto.BattleResponse | null> {
        void this.messageLogger?.logOut(
            MATCHMAKING_INIT_PATH,
            request,
        );

        return this.manager.call<battleProto.BattleResponse>(
            (client, cb) => client.init(request, metadata, cb)
        ).then((response) => {
            void this.messageLogger?.logIn(MATCHMAKING_INIT_PATH, response);

            return response;
        }).catch((err) => {
            logger.error("Matchmaking init failed:", err);

            void this.messageLogger?.logIn(
                MATCHMAKING_INIT_PATH,
                {error: (err as Error)?.message ?? String(err)},
            );

            return null;
        });
    }

    /** Игрок ушёл из очереди набирающейся битвы. Ошибка логируется, не пробрасывается. */
    async leave(request: matchmakingProto.BattleLeaveRequest): Promise<void> {
        await this.manager.call(
            (client, cb) => client.leave(request, new grpc.Metadata(), cb)
        ).catch((err) => {
            logger.error("Matchmaking leave failed:", err);
        });
    }

    /** Heartbeat очереди за игроков на связи. Ошибка логируется, не пробрасывается. */
    async touch(request: matchmakingProto.BattleTouchRequest): Promise<void> {
        await this.manager.call(
            (client, cb) => client.touch(request, new grpc.Metadata(), cb)
        ).catch((err) => {
            logger.error("Matchmaking touch failed:", err);
        });
    }
}

export default MatchmakingClient;
