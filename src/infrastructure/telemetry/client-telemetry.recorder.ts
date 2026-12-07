import * as streamingProto from "../../contracts/proto/streaming";
import logger from "@shared/logger";
import {createServiceMeter, type Attributes, type Meter} from "@shared/otel";

/** Границы гистограмм RTT, мс. */
const RTT_BUCKETS_MS = [10, 20, 35, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000, 5000];
/** Границы гистограммы интервалов между снимками, мс (снимки — раз в 50 мс). */
const INTERVAL_BUCKETS_MS = [10, 25, 40, 50, 60, 75, 100, 150, 200, 300, 500, 1000];

/** Границы гистограмм длительности кадра (build / raster), мс: бюджет 120 Гц — 8.3, 60 Гц — 16.7. */
const FRAME_BUCKETS_MS = [1, 2, 4, 6, 8.3, 12, 16.7, 25, 33, 50, 100, 250];
/** Границы гистограммы поправки позиции участника, игровые единицы. */
const CORRECTION_BUCKETS = [0.5, 1, 2, 5, 10, 20, 40, 60, 100, 200, 500];
/** Границы гистограммы дорисовки от снимка, мс (отрицательное — назад). */
const EXTRAPOLATION_BUCKETS_MS = [-100, -50, -25, -10, 0, 10, 25, 50, 75, 100, 150, 200, 250];
/** Границы гистограммы опоздания снимка против часов воспроизведения, мс. */
const LATENESS_BUCKETS_MS = [-200, -100, -50, -20, -10, 0, 10, 20, 50, 100, 200, 500];
/** Границы гистограммы «касание → пакет», мс (пакеты — раз в 100 мс). */
const INPUT_BUCKETS_MS = [1, 5, 10, 25, 50, 75, 100, 150, 200, 300, 500, 1000];
/** Границы гистограммы «пакет → подтверждение engine», мс. */
const ACK_BUCKETS_MS = [25, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000];
/** Границы гистограммы участников битвы. */
const PARTICIPANTS_BUCKETS = [0, 1, 2, 3, 5, 8, 10, 15, 20, 30, 50];

const PLATFORMS = new Set(["android", "ios", "web", "linux", "macos", "windows", "fuchsia"]);
const NETWORKS = new Set(["wifi", "cellular", "ethernet", "vpn", "none", "other"]);
/** Частоты экранов для метки refresh: значение ±5 Гц от известной, иначе other. */
const REFRESH_RATES = [60, 90, 120, 144];
const DEVICE_MODEL_PATTERN = /^[\w .,()+-]{1,64}$/;
const BATTLE_ID_PATTERN = /^[\w-]{1,64}$/;
/** Предел поправки позиции, ед: больше — мусор. */
const MAX_DISTANCE = 10_000;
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
    /** DODGEPOINT-32: что видит игрок. */
    render: {
        frameBuildMs: number[];
        frameRasterMs: number[];
        correctionSelf: number[];
        correctionOthers: number[];
        extrapolationMs: number[];
        clockLatenessMs: number[];
        inputLatencyMs: number[];
        moveAckMs: number[];
        frames: number;
        framesJanky: number;
        framesLong: number;
        correctionSnaps: number;
        extrapolationClamped: number;
        clockResets: number;
        networkChanges: number;
        backgroundMs: number;
        battleHumans: number;
        battleBots: number;
    };
    /** В лог, не в метки: для сверки отчёта с логами и метриками сервера. */
    context: {
        battleId: string;
        tickFrom: number;
        tickTo: number;
        deviceModel: string;
        cpuCores: number;
    };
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

const samples = (values: number[] | undefined, max = MAX_SAMPLE_MS, min = 0): number[] =>
    (values ?? [])
        .slice(0, MAX_SAMPLES)
        .filter(value => Number.isFinite(value) && value >= min && value <= max);

/** Выборки со знаком (отрицательное — раньше / назад). */
const signedSamples = (values: number[] | undefined): number[] => samples(values, MAX_SAMPLE_MS, -MAX_SAMPLE_MS);

const refreshLabel = (hz: number | undefined): string => {
    if (!Number.isFinite(hz) || !hz) {
        return "unknown";
    }

    const known = REFRESH_RATES.find(rate => Math.abs(rate - hz) <= 5);

    return known ? String(known) : "other";
};

/** Класс устройства по числу ядер: метка без модели (модели — неограниченная кардинальность). */
const deviceClass = (cores: number | undefined): string => {
    if (!Number.isFinite(cores) || !cores || cores <= 0) {
        return "unknown";
    }

    return cores <= 4 ? "low" : cores <= 6 ? "mid" : "high";
};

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
        network: NETWORKS.has(report.network) ? report.network : "unknown",
        refresh: refreshLabel(report.refreshRateHz),
        device_class: deviceClass(report.cpuCores),
    },
    rttMs: samples(report.rttMs),
    snapshotIntervalMs: samples(report.snapshotIntervalMs),
    render: {
        frameBuildMs: samples(report.frameBuildMs),
        frameRasterMs: samples(report.frameRasterMs),
        correctionSelf: samples(report.correctionSelf, MAX_DISTANCE),
        correctionOthers: samples(report.correctionOthers, MAX_DISTANCE),
        extrapolationMs: signedSamples(report.extrapolationMs),
        clockLatenessMs: signedSamples(report.clockLatenessMs),
        inputLatencyMs: samples(report.inputLatencyMs),
        moveAckMs: samples(report.moveAckMs),
        frames: counter(report.frames),
        framesJanky: counter(report.framesJanky),
        framesLong: counter(report.framesLong),
        correctionSnaps: counter(report.correctionSnaps),
        extrapolationClamped: counter(report.extrapolationClamped),
        clockResets: counter(report.clockResets),
        networkChanges: counter(report.networkChanges),
        backgroundMs: counter(report.backgroundMs),
        battleHumans: counter(report.battleHumans),
        battleBots: counter(report.battleBots),
    },
    context: {
        battleId: BATTLE_ID_PATTERN.test(report.battleId) ? report.battleId : "",
        tickFrom: counter(report.tickFrom),
        tickTo: counter(report.tickTo),
        deviceModel: DEVICE_MODEL_PATTERN.test(report.deviceModel) ? report.deviceModel : "",
        cpuCores: Math.min(counter(report.cpuCores), 256),
    },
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
    private readonly frameBuild;
    private readonly frameRaster;
    private readonly frames;
    private readonly framesJanky;
    private readonly framesLong;
    private readonly correction;
    private readonly correctionSnaps;
    private readonly extrapolation;
    private readonly extrapolationClamped;
    private readonly clockLateness;
    private readonly clockResets;
    private readonly inputLatency;
    private readonly moveAck;
    private readonly networkChanges;
    private readonly background;
    private readonly battleParticipants;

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

        this.frameBuild = meter.createHistogram("client.frame.build", {
            description: "Build кадра Flutter (UI-поток)",
            unit: "ms",
            advice: {explicitBucketBoundaries: FRAME_BUCKETS_MS},
        });
        this.frameRaster = meter.createHistogram("client.frame.raster", {
            description: "Raster кадра Flutter (GPU-поток)",
            unit: "ms",
            advice: {explicitBucketBoundaries: FRAME_BUCKETS_MS},
        });
        this.frames = meter.createCounter("client.frames", {description: "Кадры во время битвы"});
        this.framesJanky = meter.createCounter("client.frames.janky", {description: "Кадры дольше бюджета экрана"});
        this.framesLong = meter.createCounter("client.frames.long", {description: "Кадры дольше 50 мс"});
        this.correction = meter.createHistogram("client.render.correction", {
            description: "Прыжок участника при применении нового снимка, игровые единицы (target = self | others)",
            advice: {explicitBucketBoundaries: CORRECTION_BUCKETS},
        });
        this.correctionSnaps = meter.createCounter("client.render.snaps", {
            description: "Прыжки больше порога сглаживания: показаны сразу",
        });
        this.extrapolation = meter.createHistogram("client.render.extrapolation", {
            description: "Насколько отрисовка своего участника ушла от снимка (отрицательное — назад)",
            unit: "ms",
            advice: {explicitBucketBoundaries: EXTRAPOLATION_BUCKETS_MS},
        });
        this.extrapolationClamped = meter.createCounter("client.render.extrapolation_clamped", {
            description: "Дорисовка упёрлась в предел: снимки не успевают",
        });
        this.clockLateness = meter.createHistogram("client.clock.lateness", {
            description: "Опоздание снимка против часов воспроизведения (отрицательное — раньше)",
            unit: "ms",
            advice: {explicitBucketBoundaries: LATENESS_BUCKETS_MS},
        });
        this.clockResets = meter.createCounter("client.clock.resets", {description: "Сбросы часов воспроизведения"});
        this.inputLatency = meter.createHistogram("client.input.latency", {
            description: "Касание → управляющий пакет отправлен",
            unit: "ms",
            advice: {explicitBucketBoundaries: INPUT_BUCKETS_MS},
        });
        this.moveAck = meter.createHistogram("client.move.ack", {
            description: "Управляющий пакет отправлен → engine подтвердил его в снимке (last_intent_seq)",
            unit: "ms",
            advice: {explicitBucketBoundaries: ACK_BUCKETS_MS},
        });
        this.networkChanges = meter.createCounter("client.network.changes", {description: "Смены типа сети"});
        this.background = meter.createCounter("client.background", {
            description: "Время приложения в фоне",
            unit: "ms",
        });
        this.battleParticipants = meter.createHistogram("client.battle.participants", {
            description: "Активные участники битвы в отчёте клиента (kind = human | bot)",
            advice: {explicitBucketBoundaries: PARTICIPANTS_BUCKETS},
        });
    }

    static forService(serviceName: string): ClientTelemetryRecorder {
        return new ClientTelemetryRecorder(createServiceMeter(serviceName));
    }

    record(report: streamingProto.ClientTelemetry): void {
        const {attributes, rttMs, snapshotIntervalMs, counters, render, context} = sanitizeClientTelemetry(report);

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

        this.recordRender(render, attributes);

        if (context.battleId) {
            // Отчёт с битвой — в лог: battleId и диапазон tick связывают его с логами сервера.
            logger.info({
                clientTelemetry: {
                    ...context,
                    platform: attributes.platform,
                    network: attributes.network,
                    frames: render.frames,
                    framesJanky: render.framesJanky,
                    snaps: render.correctionSnaps,
                    clockResets: render.clockResets,
                },
            }, "client telemetry");
        }
    }

    private recordRender(render: SanitizedClientTelemetry["render"], attributes: Attributes): void {
        const histograms: Array<[{record(value: number, attributes?: Attributes): void}, number[], Attributes]> = [
            [this.frameBuild, render.frameBuildMs, attributes],
            [this.frameRaster, render.frameRasterMs, attributes],
            [this.correction, render.correctionSelf, {...attributes, target: "self"}],
            [this.correction, render.correctionOthers, {...attributes, target: "others"}],
            [this.extrapolation, render.extrapolationMs, attributes],
            [this.clockLateness, render.clockLatenessMs, attributes],
            [this.inputLatency, render.inputLatencyMs, attributes],
            [this.moveAck, render.moveAckMs, attributes],
        ];

        for (const [histogram, values, labels] of histograms) {
            for (const value of values) {
                histogram.record(value, labels);
            }
        }

        this.frames.add(render.frames, attributes);
        this.framesJanky.add(render.framesJanky, attributes);
        this.framesLong.add(render.framesLong, attributes);
        this.correctionSnaps.add(render.correctionSnaps, attributes);
        this.extrapolationClamped.add(render.extrapolationClamped, attributes);
        this.clockResets.add(render.clockResets, attributes);
        this.networkChanges.add(render.networkChanges, attributes);
        this.background.add(render.backgroundMs, attributes);

        // Участники — только из отчётов идущей битвы.
        if (render.battleHumans || render.battleBots) {
            this.battleParticipants.record(render.battleHumans, {...attributes, kind: "human"});
            this.battleParticipants.record(render.battleBots, {...attributes, kind: "bot"});
        }
    }
}

export default ClientTelemetryRecorder;
