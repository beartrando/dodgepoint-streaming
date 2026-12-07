import * as engineProto from '../../../contracts/proto/engine';
import * as battleProto from '../../../contracts/proto/battle';
import * as grpc from '@grpc/grpc-js';
import logger from "@shared/logger";
import {injectTraceparent, LOW_PRIORITY, runWithTraceparent, SpanKind, withSpan} from "@shared/otel";
import {type MessageLogger} from "@shared/persistent-logger";
import BattleUpdatedUseCase from "../../../application/use-cases/battle/battle-updated";
import BattleStartResultUseCase from "../../../application/use-cases/battle/battle-start-result";
import StreamInterface from "../interfaces/stream.interface";
import {ENGINE_BATTLE_CHANNEL_PATH} from "../../persistent-logger/stream-constants";
import StreamingMetrics, {ENGINE_REQUEST_TYPES, messageType} from "../../telemetry/streaming.metrics";


export class EngineStream implements StreamInterface<engineProto.BattleRequest> {
    private stream: grpc.ClientDuplexStream<any, any> | null = null;
    private client: engineProto.EngineClient | null = null;
    private reconnectDelay = 1000;
    private maxDelay = 10000;
    private heartbeatInterval: NodeJS.Timeout | null = null;
    private heartbeatPeriod = 5000;
    private reconnectScheduled = false;
    /** Когда отправлен ещё не отвеченный ping, мс (для RTT). */
    private pingSentAt: number | null = null;
    private connectedOnce = false;

    constructor(
        private readonly serviceEngineUrl: string,
        private readonly battleUpdatedUseCase: BattleUpdatedUseCase,
        private readonly battleStartResultUseCase: BattleStartResultUseCase,
        private readonly messageLogger?: MessageLogger,
        private readonly metrics?: StreamingMetrics,
    ) {
    }

    getEngineStream = () => {
        if (!this.stream) {
            throw new Error('Engine stream is not initialized');
        }

        return this.stream;
    }

    connect = () => {
        if (this.stream) {
            logger.log('Garbage stream was cancelled...')
            this.stream.cancel?.();
            this.stopHeartbeat();
        }

        logger.log('Connection stream engine...')

        if (this.connectedOnce) {
            this.metrics?.engineReconnected();
        }

        this.connectedOnce = true;
        this.pingSentAt = null;

        this.client = new engineProto.EngineClient(
            this.serviceEngineUrl,
            grpc.credentials.createInsecure()
        );

        this.stream = this.client.battleChannel();


        const channel = this.client.getChannel();

        logger.log(
            'Engine gRPC state:',
            channel.getConnectivityState(true)
        );

        let previousState = -1;
        const watchGrpcState = () => {
            const state = channel.getConnectivityState(false);

            if (previousState != state) {
                logger.log('Engine gRPC state:', state);
                previousState = state;
            }

            channel.watchConnectivityState(
                state,
                Date.now() + 5000,
                () => watchGrpcState(),
            );
        };

        watchGrpcState();


        this.stream.on('data', (message: engineProto.BattleResponse) => {
            runWithTraceparent(message.traceparent, () => {
                try {
                    this.reconnectDelay = 1000

                    if (message.ping) {
                        this.metrics?.engineMessageReceived('ping');

                        if (this.pingSentAt !== null) {
                            this.metrics?.enginePong(Date.now() - this.pingSentAt);
                            this.pingSentAt = null;
                        }

                        return;
                    }

                    if (message.start) {
                        this.metrics?.engineMessageReceived('start');
                        void this.messageLogger?.logIn(ENGINE_BATTLE_CHANNEL_PATH, message.start);
                        this.battleStartResultUseCase.execute(message.start);
                        return;
                    }

                    if (message.battle) {
                        this.metrics?.engineMessageReceived('battle');
                        this.metrics?.engineSnapshot(message.battle.id, message.battle.tick, message.battle.worldTimeMs);

                        // Снимки идущей битвы приходят на каждом шаге симуляции —
                        // в persistent-logger пишутся только остальные состояния.
                        if (message.battle.status !== battleProto.BattleStatus.STARTED) {
                            void this.messageLogger?.logIn(
                                ENGINE_BATTLE_CHANNEL_PATH,
                                message.battle,
                            );
                        }

                        // execute рассылает снимок синхронно — замер покрывает отправку во все сокеты.
                        const startedAt = performance.now();
                        this.metrics?.forwardStarted();
                        void this.battleUpdatedUseCase.execute(message.battle);
                        this.metrics?.snapshotForwarded(performance.now() - startedAt);
                    }
                } catch (e) {
                    logger.log(e);
                }
            });
        });

        const handleDisconnect = () => {
            this.stopHeartbeat();
            this.scheduleReconnect();
        };

        this.stream.on('error', (err) => {
            console.error('Stream error:', err);

            this.stopHeartbeat();
            handleDisconnect();
        });

        this.stream.on('end', () => {
            console.warn('Stream ended');
            handleDisconnect();
        });

        this.stream.on('close', () => {
            console.warn('Stream closed');
            handleDisconnect();
        });


        this.startHeartbeat();

        return this.stream;
    }


    disconnect(): void {
        this.stopHeartbeat();
        this.stream?.cancel();
        this.stream = null;
        this.client = null;
    }

    write(data: engineProto.BattleRequest) {
        // logger.info(data);
        if (!this.stream) {
            throw new Error('Engine stream not initialized');
        }

        const stream = this.stream;

        void withSpan(
            'grpc.engine.send',
            () => {
                data.traceparent = injectTraceparent();

                // ping и непрерывные управляющие пакеты не логируются.
                if (!data.ping && !data.move) {
                    void this.messageLogger?.logOut(
                        ENGINE_BATTLE_CHANNEL_PATH,
                        data,
                    );
                }

                const flushed = stream.write(data);
                this.metrics?.engineMessageSent(messageType(data, ENGINE_REQUEST_TYPES), flushed);
            },
            {
                kind: SpanKind.PRODUCER,
                attributes: {
                    'rpc.system': 'grpc',
                    'rpc.service': 'engine.Engine',
                    ...(data.move || data.ping ? LOW_PRIORITY : {}),
                },
            },
        );
    }

    scheduleReconnect = () => {

        if (this.reconnectScheduled) {
            return;
        }

        this.reconnectScheduled = true;

        // logger.log('scheduleReconnect', this.reconnectDelay);
        this.stopHeartbeat();
        setTimeout(() => {

            this.reconnectScheduled = false;
            this.reconnectDelay = Math.min(this.reconnectDelay * 2, this.maxDelay);

            this.connect();
        }, this.reconnectDelay);
    }

    startHeartbeat = () => {
        this.stopHeartbeat();
        this.heartbeatInterval = setInterval(() => {
            if (this.stream) {
                // logger.log('ping engine stream');
                // Ответ на предыдущий ping не пришёл — RTT считается от нового.
                this.pingSentAt = Date.now();
                const flushed = this.stream.write({
                    ping: {timestamp: new Date()}
                });
                this.metrics?.engineMessageSent('ping', flushed);
            }
        }, this.heartbeatPeriod); // каждые 5 секунд
    }

    stopHeartbeat = () => {
        if (this.heartbeatInterval) {
            clearInterval(this.heartbeatInterval);
            this.heartbeatInterval = null;
        }
    }
}

export default EngineStream;
