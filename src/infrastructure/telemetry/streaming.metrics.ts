import {WebSocket} from "ws";
import {getMeter, type Meter} from "@shared/otel";
import PacketSequenceTracker from "./packet-sequence.tracker";

/** Границы гистограмм RTT, мс. */
const RTT_BUCKETS_MS = [1, 2, 5, 10, 20, 35, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000, 5000];
/** Границы гистограмм интервалов прихода пакетов, мс (намерения — 100 мс, снимки — 50 мс). */
const INTERVAL_BUCKETS_MS = [5, 10, 25, 40, 50, 60, 75, 100, 125, 150, 200, 300, 500, 750, 1000];
/** Границы гистограммы времени пересылки снимка engine → сокеты, мс. */
const FORWARD_BUCKETS_MS = [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 25, 50, 100];
/** Границы гистограммы неотправленного буфера сокета, байт. */
const BUFFERED_BUCKETS_BYTES = [0, 1024, 4096, 16384, 65536, 262144, 1048576];

export type WsDisconnectReason = "close" | "error" | "heartbeat_timeout";

/**
 * Сетевая телеметрия streaming. Два независимых участка:
 *  - ws — клиенты и боты ↔ streaming (WebSocket);
 *  - engine — streaming ↔ engine (bidi gRPC BattleChannel).
 * Только агрегаты по сервису — без разбивки по битвам и участникам.
 */
export class StreamingMetrics {
    private readonly socketIds = new WeakMap<WebSocket, number>();
    private readonly openSockets = new WeakSet<WebSocket>();
    private readonly pingSentAt = new WeakMap<WebSocket, number>();
    private nextSocketId = 1;

    private readonly wsMoves = new PacketSequenceTracker();
    private readonly engineSnapshots = new PacketSequenceTracker();

    private readonly wsConnections;
    private readonly wsDisconnects;
    private readonly wsReceived;
    private readonly wsSent;
    private readonly wsSendDropped;
    private readonly wsBuffered;
    private readonly wsRtt;
    private readonly wsMoveMissed;
    private readonly wsMoveSeqReset;
    private readonly wsMoveInterval;

    private readonly engineReceived;
    private readonly engineSent;
    private readonly engineBackpressure;
    private readonly engineRtt;
    private readonly engineReconnects;
    private readonly engineSnapshotMissed;
    private readonly engineSnapshotStale;
    private readonly engineSnapshotInterval;
    private readonly forwardDuration;

    constructor(meter: Meter = getMeter()) {
        this.wsConnections = meter.createUpDownCounter("streaming.ws.connections", {
            description: "Открытые авторизованные WebSocket-соединения",
        });
        this.wsDisconnects = meter.createCounter("streaming.ws.disconnects", {
            description: "Закрытые WebSocket-соединения по причине",
        });
        this.wsReceived = meter.createCounter("streaming.ws.received", {
            description: "Входящие WebSocket-сообщения по типу",
        });
        this.wsSent = meter.createCounter("streaming.ws.sent", {
            description: "Исходящие WebSocket-сообщения по типу",
        });
        this.wsSendDropped = meter.createCounter("streaming.ws.send_dropped", {
            description: "Сообщения, не отправленные из-за закрытого сокета",
        });
        this.wsBuffered = meter.createHistogram("streaming.ws.buffered", {
            description: "Неотправленный буфер сокета в момент отправки (рост — клиент не успевает принимать)",
            unit: "By",
            advice: {explicitBucketBoundaries: BUFFERED_BUCKETS_BYTES},
        });
        this.wsRtt = meter.createHistogram("streaming.ws.rtt", {
            description: "RTT WebSocket ping → pong (heartbeat сервера)",
            unit: "ms",
            advice: {explicitBucketBoundaries: RTT_BUCKETS_MS},
        });
        this.wsMoveMissed = meter.createCounter("streaming.ws.move.missed", {
            description: "Пропущенные управляющие пакеты клиента (разрывы в seq)",
        });
        this.wsMoveSeqReset = meter.createCounter("streaming.ws.move.seq_reset", {
            description: "seq не больше предыдущего в рамках соединения",
        });
        this.wsMoveInterval = meter.createHistogram("streaming.ws.move.interval", {
            description: "Интервал между управляющими пакетами одного соединения",
            unit: "ms",
            advice: {explicitBucketBoundaries: INTERVAL_BUCKETS_MS},
        });

        this.engineReceived = meter.createCounter("streaming.engine.received", {
            description: "Сообщения из engine BattleChannel по типу",
        });
        this.engineSent = meter.createCounter("streaming.engine.sent", {
            description: "Сообщения в engine BattleChannel по типу",
        });
        this.engineBackpressure = meter.createCounter("streaming.engine.backpressure", {
            description: "Записи в BattleChannel, после которых буфер stream переполнен (write() = false)",
        });
        this.engineRtt = meter.createHistogram("streaming.engine.rtt", {
            description: "RTT ping → pong по BattleChannel",
            unit: "ms",
            advice: {explicitBucketBoundaries: RTT_BUCKETS_MS},
        });
        this.engineReconnects = meter.createCounter("streaming.engine.reconnects", {
            description: "Переподключения BattleChannel",
        });
        this.engineSnapshotMissed = meter.createCounter("streaming.engine.snapshot.missed", {
            description: "Пропущенные снимки engine (разрывы в BattleObject.tick)",
        });
        this.engineSnapshotStale = meter.createCounter("streaming.engine.snapshot.stale", {
            description: "Снимки engine с tick не новее уже полученного (в т.ч. после перезапуска engine)",
        });
        this.engineSnapshotInterval = meter.createHistogram("streaming.engine.snapshot.interval", {
            description: "Интервал между снимками одной битвы из engine",
            unit: "ms",
            advice: {explicitBucketBoundaries: INTERVAL_BUCKETS_MS},
        });
        this.forwardDuration = meter.createHistogram("streaming.forward.duration", {
            description: "Пересылка снимка engine во все сокеты битвы",
            unit: "ms",
            advice: {explicitBucketBoundaries: FORWARD_BUCKETS_MS},
        });

        // Счётчики редких событий создаются сразу: без потерь ряд должен быть 0, а не отсутствовать.
        for (const counter of [
            this.wsMoveMissed, this.wsMoveSeqReset, this.engineBackpressure, this.engineReconnects,
            this.engineSnapshotMissed, this.engineSnapshotStale,
        ]) {
            counter.add(0);
        }
    }

    /* ---- WebSocket ---- */

    wsOpened(ws: WebSocket): void {
        if (this.openSockets.has(ws)) {
            return;
        }

        this.openSockets.add(ws);
        this.socketIds.set(ws, this.nextSocketId++);
        this.wsConnections.add(1);
    }

    wsClosed(ws: WebSocket, reason: WsDisconnectReason): void {
        if (!this.openSockets.has(ws)) {
            return;
        }

        this.openSockets.delete(ws);
        this.wsMoves.forget(this.socketKey(ws));
        this.wsConnections.add(-1);
        this.wsDisconnects.add(1, {reason});
    }

    wsMessageReceived(type: string): void {
        this.wsReceived.add(1, {type});
    }

    wsMove(ws: WebSocket, seq: number, nowMs = Date.now()): void {
        const observation = this.wsMoves.observe(this.socketKey(ws), seq, nowMs);

        if (observation.missed) {
            this.wsMoveMissed.add(observation.missed);
        }

        if (observation.reset) {
            this.wsMoveSeqReset.add(1);
        }

        if (observation.intervalMs !== null) {
            this.wsMoveInterval.record(observation.intervalMs);
        }
    }

    wsMessageSent(ws: WebSocket, type: string): void {
        this.wsSent.add(1, {type});
        this.wsBuffered.record(ws.bufferedAmount);
    }

    wsMessageDropped(type: string): void {
        this.wsSendDropped.add(1, {type});
    }

    wsPingSent(ws: WebSocket, nowMs = Date.now()): void {
        this.pingSentAt.set(ws, nowMs);
    }

    wsPongReceived(ws: WebSocket, nowMs = Date.now()): void {
        const sentAt = this.pingSentAt.get(ws);

        if (sentAt === undefined) {
            return;
        }

        this.pingSentAt.delete(ws);
        this.wsRtt.record(nowMs - sentAt);
    }

    /* ---- engine BattleChannel ---- */

    engineMessageReceived(type: string): void {
        this.engineReceived.add(1, {type});
    }

    engineMessageSent(type: string, flushed: boolean): void {
        this.engineSent.add(1, {type});

        if (!flushed) {
            this.engineBackpressure.add(1);
        }
    }

    enginePong(rttMs: number): void {
        this.engineRtt.record(rttMs);
    }

    engineReconnected(): void {
        this.engineReconnects.add(1);
    }

    engineSnapshot(battleId: string, tick: number, nowMs = Date.now()): void {
        // tick = 0 — снимок не с шага симуляции (join/leave): в последовательность не входит.
        if (!tick) {
            return;
        }

        const observation = this.engineSnapshots.observe(battleId, tick, nowMs);

        if (observation.missed) {
            this.engineSnapshotMissed.add(observation.missed);
        }

        if (observation.reset) {
            this.engineSnapshotStale.add(1);
        }

        if (observation.intervalMs !== null) {
            this.engineSnapshotInterval.record(observation.intervalMs);
        }
    }

    snapshotForwarded(durationMs: number): void {
        this.forwardDuration.record(durationMs);
    }

    private socketKey(ws: WebSocket): string {
        return String(this.socketIds.get(ws) ?? 0);
    }
}

/** Типы входящих WebSocket-сообщений (поля oneof streaming.BattleRequest). */
export const WS_REQUEST_TYPES = ["move", "ping", "telemetry", "init", "start", "leave", "connectBot"];
/** Типы исходящих WebSocket-сообщений (поля oneof streaming.BattleResponse). */
export const WS_RESPONSE_TYPES = ["battle", "pong", "ping", "error"];
/** Типы сообщений в engine (поля oneof engine.BattleRequest). */
export const ENGINE_REQUEST_TYPES = ["move", "ping", "create", "start", "leave", "disconnect"];

/** Тип сообщения по заполненному полю oneof. */
export const messageType = (message: object, types: string[]): string =>
    types.find(type => (message as Record<string, unknown>)[type]) ?? "unknown";

export default StreamingMetrics;
