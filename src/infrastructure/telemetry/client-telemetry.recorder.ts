import * as streamingProto from "../../contracts/proto/streaming";
import {createServiceMeter, type Attributes, type Meter} from "@shared/otel";

/** Границы гистограмм RTT, мс. */
const RTT_BUCKETS_MS = [10, 20, 35, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000, 5000];
/** Границы гистограммы интервалов между снимками, мс (снимки — раз в 50 мс). */
const INTERVAL_BUCKETS_MS = [10, 25, 40, 50, 60, 75, 100, 150, 200, 300, 500, 1000];

const PLATFORMS = new Set(["android", "ios", "web", "linux", "macos", "windows", "fuchsia"]);
const APP_VERSION_PATTERN = /^[\w.+-]{1,32}$/;
/** Предел выборок одного типа в отчёте: защищает от раздутых пакетов. */
const MAX_SAMPLES = 1000;
/** Предел значения выборки, мс: всё больше — мусор или зависание клиента. */
const MAX_SAMPLE_MS = 60_000;
/** Предел счётчика в отчёте. */
const MAX_COUNTER = 100_000;

export type SanitizedClientTelemetry = {
    attributes: Attributes;
    rttMs: number[];
    snapshotIntervalMs: number[];
    counters: {
        pingsSent: number;
        pongsReceived: number;
        snapshotsReceived: number;
        snapshotsMissed: number;
        snapshotsStale: number;
        movesSent: number;
        movesDropped: number;
        connectionsLost: number;
    };
};

const samples = (values: number[] | undefined): number[] =>
    (values ?? [])
        .slice(0, MAX_SAMPLES)
        .filter(value => Number.isFinite(value) && value >= 0 && value <= MAX_SAMPLE_MS);

const counter = (value: number | undefined): number =>
    Number.isFinite(value) && value! > 0 ? Math.min(Math.floor(value!), MAX_COUNTER) : 0;

/**
 * Отчёт приходит от клиента — данным не доверяем: значения меток ограничены
 * известным набором (иначе неограниченная кардинальность в Prometheus),
 * выборки и счётчики — разумными пределами.
 */
export const sanitizeClientTelemetry = (report: streamingProto.ClientTelemetry): SanitizedClientTelemetry => ({
    attributes: {
        platform: PLATFORMS.has(report.platform) ? report.platform : "unknown",
        app_version: APP_VERSION_PATTERN.test(report.appVersion) ? report.appVersion : "unknown",
    },
    rttMs: samples(report.rttMs),
    snapshotIntervalMs: samples(report.snapshotIntervalMs),
    counters: {
        pingsSent: counter(report.pingsSent),
        pongsReceived: counter(report.pongsReceived),
        snapshotsReceived: counter(report.snapshotsReceived),
        snapshotsMissed: counter(report.snapshotsMissed),
        snapshotsStale: counter(report.snapshotsStale),
        movesSent: counter(report.movesSent),
        movesDropped: counter(report.movesDropped),
        connectionsLost: counter(report.connectionsLost),
    },
});

/**
 * Публикует телеметрию клиентов (front) как метрики отдельного сервиса —
 * в Prometheus они идут под собственным job, независимо от метрик streaming.
 * Имена метрик `client.*` совпадают с метриками бота: их можно сравнивать.
 */
export class ClientTelemetryRecorder {
    private readonly reports;
    private readonly rtt;
    private readonly snapshotInterval;
    private readonly pingsSent;
    private readonly pongsReceived;
    private readonly snapshotsReceived;
    private readonly snapshotsMissed;
    private readonly snapshotsStale;
    private readonly movesSent;
    private readonly movesDropped;
    private readonly connectionsLost;

    constructor(meter: Meter) {
        this.reports = meter.createCounter("client.reports", {
            description: "Принятые отчёты телеметрии клиентов",
        });
        this.rtt = meter.createHistogram("client.rtt", {
            description: "RTT ping → pong, измеренный клиентом",
            unit: "ms",
            advice: {explicitBucketBoundaries: RTT_BUCKETS_MS},
        });
        this.snapshotInterval = meter.createHistogram("client.snapshot.interval", {
            description: "Интервал между снимками идущей битвы на клиенте",
            unit: "ms",
            advice: {explicitBucketBoundaries: INTERVAL_BUCKETS_MS},
        });
        this.pingsSent = meter.createCounter("client.ping.sent", {description: "Отправленные ping"});
        this.pongsReceived = meter.createCounter("client.pong.received", {description: "Полученные pong"});
        this.snapshotsReceived = meter.createCounter("client.snapshot.received", {description: "Полученные снимки идущей битвы"});
        this.snapshotsMissed = meter.createCounter("client.snapshot.missed", {description: "Пропущенные снимки (разрывы в tick)"});
        this.snapshotsStale = meter.createCounter("client.snapshot.stale", {description: "Снимки с tick не новее уже полученного"});
        this.movesSent = meter.createCounter("client.move.sent", {description: "Отправленные управляющие пакеты"});
        this.movesDropped = meter.createCounter("client.move.dropped", {description: "Управляющие пакеты, не отправленные из-за отсутствия соединения"});
        this.connectionsLost = meter.createCounter("client.connection.lost", {description: "Потери соединения"});
    }

    static forService(serviceName: string): ClientTelemetryRecorder {
        return new ClientTelemetryRecorder(createServiceMeter(serviceName));
    }

    record(report: streamingProto.ClientTelemetry): void {
        const {attributes, rttMs, snapshotIntervalMs, counters} = sanitizeClientTelemetry(report);

        this.reports.add(1, attributes);

        for (const value of rttMs) {
            this.rtt.record(value, attributes);
        }

        for (const value of snapshotIntervalMs) {
            this.snapshotInterval.record(value, attributes);
        }

        this.pingsSent.add(counters.pingsSent, attributes);
        this.pongsReceived.add(counters.pongsReceived, attributes);
        this.snapshotsReceived.add(counters.snapshotsReceived, attributes);
        this.snapshotsMissed.add(counters.snapshotsMissed, attributes);
        this.snapshotsStale.add(counters.snapshotsStale, attributes);
        this.movesSent.add(counters.movesSent, attributes);
        this.movesDropped.add(counters.movesDropped, attributes);
        this.connectionsLost.add(counters.connectionsLost, attributes);
    }
}

export default ClientTelemetryRecorder;
