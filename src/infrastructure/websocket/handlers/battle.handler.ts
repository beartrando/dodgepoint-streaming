import {WebSocket,} from "ws";
import * as streamingProto from "../../../contracts/proto/streaming";
import WebsocketHandlerInterface from "../interfaces/websocket-handler.interface";

import BattleMoveUseCase from "../../../application/use-cases/battle/battle-move";
import BattleLeaveUseCase from "../../../application/use-cases/battle/battle-leave";

import logger from "@shared/logger";
import {LOW_PRIORITY, SpanKind, withSpan} from "@shared/otel";
import {TimerService} from "@shared/timer";
import SessionAccessToken from "../../../domain/session/value-objects/session-access-token.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleStartUseCase from "../../../application/use-cases/battle/battle-start";
import {MessageLogger} from "@shared/persistent-logger";
import SocketEncoding from "../enums/socket-encoding";
import WebsocketSender from "../senders/websocket.sender";
import ClientTelemetryRecorder from "../../telemetry/client-telemetry.recorder";
import {
    WS_INCOMING_BATTLE_LEAVE_MESSAGE,
    WS_INCOMING_BATTLE_START_MESSAGE
} from "../../persistent-logger/stream-constants";

export class BattleHandler implements WebsocketHandlerInterface {
    constructor(
        private readonly timerService: TimerService<WebSocket, WebSocket>,
        private readonly startUseCase: BattleStartUseCase,
        private readonly moveUseCase: BattleMoveUseCase,
        private readonly leaveUseCase: BattleLeaveUseCase,
        private readonly messageLogger?: MessageLogger,
        private readonly sender?: WebsocketSender,
        private readonly clientTelemetryRecorder?: ClientTelemetryRecorder,
    ) {
    }

    async handle(
        ws: WebSocket,
        accessToken: SessionAccessToken,
        profileId: ProfileId,
        payload: streamingProto.BattleRequest,
        encoding: SocketEncoding = SocketEncoding.PROTOBUF,
    ): Promise<void> {
        // logger.log('battleHandler got event');
        // logger.log(payload);

        // ping и телеметрия — служебные пакеты: без спанов, чтобы не засорять трейсы.
        if (payload.ping) {
            // Ответ с тем же timestamp: по нему клиент считает RTT своими часами.
            this.sender?.writeStream(ws, streamingProto.BattleResponse.create({pong: payload.ping}), encoding);
            return;
        }

        if (payload.telemetry) {
            try {
                this.clientTelemetryRecorder?.record(payload.telemetry);
            } catch (e) {
                logger.warn(`⚠️ client telemetry rejected:`, e);
            }
            return;
        }

        return withSpan(
            'ws.battle.request',
            async () => {
                try {
                    if (payload.start) {
                        this.messageLogger?.logIn(
                            WS_INCOMING_BATTLE_START_MESSAGE,
                            payload.start,
                        );
                        this.timerService.restart(ws, ws);
                        return this.startUseCase.execute(ws, profileId, payload.start);
                    } else if (payload.move) {
                        // Управляющие пакеты идут непрерывно — в persistent-logger не пишутся.
                        this.timerService.restart(ws, ws);
                        return this.moveUseCase.execute(profileId, payload.move);
                    } else if (payload.leave) {
                        this.messageLogger?.logIn(
                            WS_INCOMING_BATTLE_LEAVE_MESSAGE,
                            payload.leave,
                        );
                        const battleId = new BattleId(payload.leave.battleId);
                        return this.leaveUseCase.execute(profileId, battleId);
                    }

                    logger.warn(`⚠️ Unknown payload type:`, payload);
                } catch (e) {
                    logger.error(`⚠️ error:`, e);
                }
            },
            {
                kind: SpanKind.SERVER,
                attributes: {
                    'messaging.system': 'websocket',
                    // Управляющие пакеты идут непрерывно — в трейсы выборочно (DODGEPOINT-31).
                    ...(payload.move ? LOW_PRIORITY : {}),
                },
            },
        );
    }

}

export default BattleHandler;
