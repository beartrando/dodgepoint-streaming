import {WebSocket} from "ws";
import * as engineProto from "../contracts/proto/engine";

import Application from "../application/application";

// Application
import HealthUseCase from "../application/use-cases/health/health";
import StatusUseCase from "../application/use-cases/health/status";
import LivezUseCase from "../application/use-cases/health/livez";
import ReadyzUseCase from "../application/use-cases/health/readyz";

import AuthorizeProfileUseCase from "../application/use-cases/auth/authorize-profile";

import BattleInitUseCase from "../application/use-cases/battle/battle-init";
import BattleMoveUseCase from "../application/use-cases/battle/battle-move";
import BattleLeaveUseCase from "../application/use-cases/battle/battle-leave";
import BattleConnectBotUseCase from "../application/use-cases/battle/battle-connect-bot";
import BattleUpdatedUseCase from "../application/use-cases/battle/battle-updated";
import WebsocketDisconnectUseCase from "../application/use-cases/websocket/websocket-disconnect";
import BattleDisconnectUseCase from "../application/use-cases/battle/battle-disconnect";

// Infrastructure
import AuthService from "../infrastructure/auth/service";
import GrpcService from "../infrastructure/grpc/service";
import JobService from "../infrastructure/job/service";
import MessageService from "../infrastructure/message/service";
import {TimerCallbackFactoryHolder, TimerService} from "@shared/timer";
import GrpcStreamService from "../infrastructure/grpc-stream/service";
import WebsocketServerService from "../infrastructure/websocket/server.service";

import ProfileClient from "../infrastructure/grpc/clients/profile.client";
import BattleClient from "../infrastructure/grpc/clients/battle.client";
import MatchmakingClient from "../infrastructure/grpc/clients/matchmaking.client";
import QueueHeartbeat from "../infrastructure/matchmaking/queue-heartbeat";
import matchmakingQueueConfig from "../infrastructure/matchmaking/config";
import EngineStream from "../infrastructure/grpc-stream/channels/engine.stream";

import HealthHandler from "../infrastructure/grpc/handlers/health.handler";
import ConnectionHandler from "../infrastructure/websocket/connection.handler";
import BattleHandler from "../infrastructure/websocket/handlers/battle.handler";

import {StateStore} from "@shared/state-store";
import BattleWebsocketsRegistry from "../infrastructure/websocket/registers/battle-websockets.registry";

import BattleTimeoutCallbackFactory from "../infrastructure/timer/callbacks/battle-timeout-callback-factory";
import WebsocketTimeoutCallbackFactory from "../infrastructure/timer/callbacks/websocket-timeout-callback-factory";
import SocketContext from "../infrastructure/websocket/types/socket-context";
import BattleTimeoutCheckUseCase from "../application/use-cases/battle/battle-timeout-check";
import BattleId from "../domain/battle/value-objects/battle-id.vo";

// Config
import authConfig from "../infrastructure/auth/auth.config";
import grpcConfig from "../infrastructure/grpc/configs/grpc.config";
import jobConfig from "../infrastructure/job/job.config";
import messageConfig from "../infrastructure/message/configs/message.config";
import messageProducersConfig from "../infrastructure/message/configs/producers.config";
import websocketServerConfig from "../infrastructure/websocket/configs/websocket-server.config";
import BattleWebsocketSender from "../infrastructure/websocket/senders/battle-websocket.sender";
import timerConfig from "../infrastructure/timer/config/config";
import BattleStartUseCase from "../application/use-cases/battle/battle-start";
import {ElasticService, MessageLogger} from "@shared/persistent-logger";
import elasticConfig from "../infrastructure/persistent-logger/elastic.config";
import persistentLoggerMessagesConfig from "../infrastructure/persistent-logger/persistent-logger-messages.config";
import {BATTLE_WS_ROUTE} from "../infrastructure/websocket/websocket.constants";
import StreamingMetrics from "../infrastructure/telemetry/streaming.metrics";
import ClientTelemetryRecorder from "../infrastructure/telemetry/client-telemetry.recorder";
import telemetryConfig from "../infrastructure/telemetry/telemetry.config";


function buildApplication(): Application {
    /*
     * Infrastructure services
     */

    // Elasticsearch: транспортные сообщения (in/out)
    const elasticService = new ElasticService(elasticConfig);

    const messageLogger = new MessageLogger(elasticService, persistentLoggerMessagesConfig);

    const authService = new AuthService(authConfig);

    const jobService = new JobService(
        jobConfig,
        messageConfig,
        messageProducersConfig,
    );

    const messageService = new MessageService(messageConfig);

    const timerCallbackFactoryHolder =
        new TimerCallbackFactoryHolder<WebSocket>();

    const timerService =
        new TimerService<WebSocket, WebSocket>(
            timerCallbackFactoryHolder,
            timerConfig.iddleWebsocketTimeLimit,
        );

    /*
     * Таймер простоя баттлов: активность по баттлу перезапускает его,
     * по срабатыванию баттл опрашивается каждые battlePollIntervalSeconds
     */
    const battleTimerCallbackFactoryHolder =
        new TimerCallbackFactoryHolder<BattleId>();

    const battleTimerService =
        new TimerService<string, BattleId>(
            battleTimerCallbackFactoryHolder,
            timerConfig.battleIdleTimeoutSeconds,
        );

    const grpcStreamService =
        new GrpcStreamService<engineProto.BattleRequest>();


    /*
     * External client
     */

    const profileClient =
        new ProfileClient(grpcConfig.serviceProfileUrl, messageLogger);

    const battleClient =
        new BattleClient(grpcConfig.serviceBattleUrl, messageLogger);

    const matchmakingClient =
        new MatchmakingClient(grpcConfig.serviceMatchmakingUrl, messageLogger);


    /*
     * State
     */

    const socketContextStore =
        new StateStore<WebSocket, SocketContext>();

    const battleWebsocketsStore =
        new StateStore<string, Set<WebSocket>>();

    /*
     * WebSocket infrastructure
     */

    const battleWebsocketsRegistry = new BattleWebsocketsRegistry(socketContextStore, battleWebsocketsStore);

    const streamingMetrics = new StreamingMetrics();
    const clientTelemetryRecorder = ClientTelemetryRecorder.forService(telemetryConfig.clientServiceName);

    const battleWebsocketSender = new BattleWebsocketSender(battleWebsocketsRegistry, battleTimerService, streamingMetrics);


    /*
     * Application — auth
     */

    const authorizeProfileUseCase =
        new AuthorizeProfileUseCase(
            profileClient,
        );


    /*
     * Application — battle
     */

    const battleLeaveUseCase =
        new BattleLeaveUseCase(
            battleWebsocketsRegistry,
            grpcStreamService,
        );

    const battleCreateUseCase =
        new BattleInitUseCase(
            battleWebsocketSender,
            battleWebsocketsRegistry,
            matchmakingClient,
        );

    const battleStartUseCase =
        new BattleStartUseCase(
            grpcStreamService,
        );

    const battleMoveUseCase =
        new BattleMoveUseCase(
            grpcStreamService,
        );

    const battleConnectBotUseCase =
        new BattleConnectBotUseCase(
            jobService,
            socketContextStore,
            battleWebsocketsStore,
            messageProducersConfig.botConnectingRequest,
        );

    const battleDisconnectUseCase =
        new BattleDisconnectUseCase(
            grpcStreamService,
        );

    const websocketDisconnectUseCase = new WebsocketDisconnectUseCase(
        battleWebsocketsRegistry,
        battleDisconnectUseCase,
        timerService,
        matchmakingClient,
    );

    const queueHeartbeat = new QueueHeartbeat(
        battleWebsocketsRegistry,
        matchmakingClient,
        matchmakingQueueConfig.heartbeatInterval,
    );

    /*
     * Timer callbacks
     */

    const websocketTimeoutCallbackFactory =
        new WebsocketTimeoutCallbackFactory(websocketDisconnectUseCase);

    timerCallbackFactoryHolder.factory =
        websocketTimeoutCallbackFactory;

    const battleTimeoutCheckUseCase = new BattleTimeoutCheckUseCase(
        battleClient,
        battleWebsocketsRegistry,
        battleWebsocketSender,
    );

    const battleTimeoutCallbackFactory = new BattleTimeoutCallbackFactory(
        battleTimeoutCheckUseCase,
        battleTimerService,
        timerConfig.battlePollIntervalSeconds,
    );

    battleTimerCallbackFactoryHolder.factory = battleTimeoutCallbackFactory;


    /*
     * WebSocket handlers
     */

    const battleHandler =
        new BattleHandler(
            timerService,
            battleCreateUseCase,
            battleStartUseCase,
            battleMoveUseCase,
            battleConnectBotUseCase,
            battleLeaveUseCase,
            messageLogger,
            battleWebsocketSender,
            clientTelemetryRecorder,
        );


    const connectionHandler =
        new ConnectionHandler(
            authService,
            authorizeProfileUseCase,
            websocketDisconnectUseCase,
            battleWebsocketsRegistry,
            battleTimerService,
            streamingMetrics,
        );

    connectionHandler.registerHandler(
        BATTLE_WS_ROUTE,
        battleHandler,
    );

    const websocketService =
        new WebsocketServerService(
            websocketServerConfig,
            connectionHandler,
            streamingMetrics,
        );


    /*
     * Engine stream
     */

    const battleUpdatedUseCase = new BattleUpdatedUseCase(battleWebsocketSender, battleWebsocketsRegistry);

    const engineStream =
        new EngineStream(
            grpcConfig.serviceEngineUrl,
            battleUpdatedUseCase,
            messageLogger,
            streamingMetrics,
        );

    grpcStreamService.stream = engineStream;


    /*
     * Health
     */

    const healthUseCase =
        new HealthUseCase(
            jobService,
            messageService,
            websocketService,
            grpcStreamService,
        );

    const statusUseCase = new StatusUseCase();
    const livezUseCase = new LivezUseCase();
    const readyzUseCase = new ReadyzUseCase();

    const healthHandler =
        new HealthHandler(
            healthUseCase,
            statusUseCase,
            livezUseCase,
            readyzUseCase,
        );


    /*
     * gRPC
     */

    const grpcService =
        new GrpcService(
            grpcConfig.port,
            healthHandler,
        );


    /*
     * Application
     */

    return new Application(
        grpcService,
        jobService,
        messageService,
        websocketService,
        grpcStreamService,
        elasticService,
        queueHeartbeat,
    );
}

export default buildApplication;
