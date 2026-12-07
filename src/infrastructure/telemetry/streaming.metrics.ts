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
/** Границы гистограммы fan-out: сколько сокетов получило один снимок. */
const FANOUT_BUCKETS = [0, 1, 2, 3, 5, 8, 10, 15, 20, 30, 50, 100];
/** Границы гистограммы задержки снимка относительно самого быстрого в битве, мс. */
const DELAY_BUCKETS_MS = [1, 2, 5, 10, 20, 35, 50, 75, 100, 150, 250, 500, 1000, 2500];
/** Сколько битв помнить для задержки снимков (старые вытесняются). */
const MAX_TRACKED_BATTLES = 1000;

/**
 * Тип клиента сокета (DODGEPOINT-31): query-параметр client при подключении.
 * Только известные значения — чтобы не плодить ряды в Prometheus.
 */
export const CLIENT_KINDS = ["bot", "android", "ios", "web", "macos", "windows", "linux"] as const;
export type ClientKind = typeof CLIENT_KINDS[number] | "unknown";

export const clientKind = (value: string | null | undefined): ClientKind => {
    const normalized = (value ?? "").trim().toLowerCase();

    return (CLIENT_KINDS as readonly string[]).includes(normalized) ? normalized as ClientKind : "unknown";
};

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
    private readonly clients = new WeakMap<WebSocket, ClientKind>();
    /** Минимальное «время прихода − время мира» снимка по битве: база для задержки. */
    private readonly snapshotBaseline = new Map<string, number>();
    /** Сколько снимков ушло в сокеты за текущую пересылку (fan-out). */
    private forwardedSockets = 0;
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
    private readonly forwardFanout;
    private readonly engineSnapshotDelay;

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

        this.forwardFanout = meter.createHistogram("streaming.forward.fanout", {
            description: "Сколько сокетов получило один снимок engine",
            advice: {explicitBucketBoundaries: FANOUT_BUCKETS},
        });
        this.engineSnapshotDelay = meter.createHistogram("streaming.engine.snapshot.delay", {
            description: "Задержка прихода снимка engine относительно самого быстрого снимка той же битвы "
                + "(по world_time_ms): очередь и задержки на участке engine → streaming",
            unit: "ms",
            advice: {explicitBucketBoundaries: DELAY_BUCKETS_MS},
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

    wsOpened(ws: WebSocket, client: ClientKind = "unknown"): void {
        if (this.openSockets.has(ws)) {
            return;
        }

        this.openSockets.add(ws);
        this.clients.set(ws, client);
        this.socketIds.set(ws, this.nextSocketId++);
        this.wsConnections.add(1, {client});
    }

    wsClosed(ws: WebSocket, reason: WsDisconnectReason): void {
        if (!this.openSockets.has(ws)) {
            return;
        }

        this.openSockets.delete(ws);
        this.wsMoves.forget(this.socketKey(ws));
        this.wsConnections.add(-1, {client: this.client(ws)});
        this.wsDisconnects.add(1, {reason, client: this.client(ws)});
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
        const client = this.client(ws);

        this.wsSent.add(1, {type, client});
        this.wsBuffered.record(ws.bufferedAmount, {client});

        if (type === "battle") {
            this.forwardedSockets++;
        }
    }

    wsMessageDropped(ws: WebSocket, type: string): void {
        this.wsSendDropped.add(1, {type, client: this.client(ws)});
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

    engineSnapshot(battleId: string, tick: number, worldTimeMs = 0, nowMs = Date.now()): void {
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
            // engine перезапустился — время мира началось заново.
            this.snapshotBaseline.delete(battleId);
        }

        if (worldTimeMs > 0) {
            this.recordSnapshotDelay(battleId, nowMs - worldTimeMs);
        }

        if (observation.intervalMs !== null) {
            this.engineSnapshotInterval.record(observation.intervalMs);
        }
    }

    /** Перед пересылкой снимка в сокеты: начать счёт fan-out. */
    forwardStarted(): void {
        this.forwardedSockets = 0;
    }

    snapshotForwarded(durationMs: number): void {
        this.forwardDuration.record(durationMs);
        this.forwardFanout.record(this.forwardedSockets);
    }

    /**
     * Часы engine и streaming не сверены, поэтому задержка — относительно самого
     * быстрого снимка битвы: offset = время прихода − время мира; задержка = offset − min.
     */
    private recordSnapshotDelay(battleId: string, offset: number): void {
        const baseline = this.snapshotBaseline.get(battleId);

        if (baseline === undefined || offset < baseline) {
            if (baseline === undefined && this.snapshotBaseline.size >= MAX_TRACKED_BATTLES) {
                const oldest = this.snapshotBaseline.keys().next().value;

                if (oldest !== undefined) {
                    this.snapshotBaseline.delete(oldest);
                }
            }

            this.snapshotBaseline.set(battleId, offset);
            this.engineSnapshotDelay.record(0);
            return;
        }

        this.engineSnapshotDelay.record(offset - baseline);
    }

    private client(ws: WebSocket): ClientKind {
        return this.clients.get(ws) ?? "unknown";
    }

    private socketKey(ws: WebSocket): string {
        return String(this.socketIds.get(ws) ?? 0);
    }
}

/** Типы входящих WebSocket-сообщений (поля oneof streaming.BattleRequest). */
export const WS_REQUEST_TYPES = ["move", "ping", "telemetry", "start", "leave"];
/** Типы исходящих WebSocket-сообщений (поля oneof streaming.BattleResponse). */
export const WS_RESPONSE_TYPES = ["battle", "pong", "ping", "error"];
/** Типы сообщений в engine (поля oneof engine.BattleRequest). */
export const ENGINE_REQUEST_TYPES = ["move", "ping", "start", "leave", "disconnect"];

/** Тип сообщения по заполненному полю oneof. */
export const messageType = (message: object, types: string[]): string =>
    types.find(type => (message as Record<string, unknown>)[type]) ?? "unknown";

export default StreamingMetrics;
