import * as streamingProto from "../../contracts/proto/streaming";
import {ClientTelemetryRecorder, sanitizeClientTelemetry} from "./client-telemetry.recorder";

jest.mock("@shared/logger", () => ({__esModule: true, default: {info: jest.fn(), warn: jest.fn(), error: jest.fn()}}));
jest.mock("@shared/otel", () => ({createServiceMeter: jest.fn()}));

const report = (overrides: Partial<streamingProto.ClientTelemetry> = {}) =>
    streamingProto.ClientTelemetry.create({
        platform: "android",
        appVersion: "1.2.3+45",
        periodMs: 10_000,
        rttMs: [40, 55.5],
        snapshotIntervalMs: [50, 51],
        pingsSent: 10,
        pongsReceived: 9,
        snapshotsReceived: 200,
        snapshotsMissed: 2,
        snapshotsStale: 1,
        movesSent: 100,
        movesDropped: 3,
        connectionsLost: 0,
        ...overrides,
    });

describe("sanitizeClientTelemetry", () => {
    it("passes a valid report through", () => {
        const result = sanitizeClientTelemetry(report());

        expect(result.attributes).toEqual({
            platform: "android", app_version: "1.2.3+45", network: "unknown", refresh: "unknown", device_class: "unknown",
        });
        expect(result.rttMs).toEqual([40, 55.5]);
        expect(result.snapshotIntervalMs).toEqual([50, 51]);
        expect(result.counters).toEqual({
            pingsSent: 10,
            pongsReceived: 9,
            snapshotsReceived: 200,
            snapshotsMissed: 2,
            snapshotsStale: 1,
            movesSent: 100,
            movesDropped: 3,
            connectionsLost: 0,
        });
    });

    it("maps unknown label values to 'unknown'", () => {
        const result = sanitizeClientTelemetry(report({platform: "toaster", appVersion: "x".repeat(100)}));

        expect(result.attributes).toMatchObject({platform: "unknown", app_version: "unknown"});
    });

    it("drops out-of-range samples and caps their number", () => {
        const result = sanitizeClientTelemetry(report({
            rttMs: [-1, NaN, Infinity, 120_000, 30],
            snapshotIntervalMs: new Array(5000).fill(50),
        }));

        expect(result.rttMs).toEqual([30]);
        expect(result.snapshotIntervalMs).toHaveLength(1000);
    });

    it("caps counters", () => {
        const result = sanitizeClientTelemetry(report({movesSent: 10_000_000}));

        expect(result.counters.movesSent).toBe(100_000);
    });

    it("DODGEPOINT-32: метки контекста — только известные значения, модель и битва — не в метки", () => {
        const result = sanitizeClientTelemetry(report({
            network: "cellular", refreshRateHz: 119.6, cpuCores: 8,
            deviceModel: "samsung SM-A515F", battleId: "4696d68f-4cf1", tickFrom: 10, tickTo: 110,
        }));

        expect(result.attributes).toMatchObject({network: "cellular", refresh: "120", device_class: "high"});
        expect(result.context).toEqual({
            battleId: "4696d68f-4cf1", tickFrom: 10, tickTo: 110, deviceModel: "samsung SM-A515F", cpuCores: 8,
        });

        const junk = sanitizeClientTelemetry(report({
            network: "5g-ultra", refreshRateHz: 75, cpuCores: 2, deviceModel: "<script>", battleId: "../../etc",
        }));

        expect(junk.attributes).toMatchObject({network: "unknown", refresh: "other", device_class: "low"});
        expect(junk.context.deviceModel).toBe("");
        expect(junk.context.battleId).toBe("");
    });

    it("DODGEPOINT-32: выборки со знаком сохраняют отрицательные, расстояния ограничены", () => {
        const result = sanitizeClientTelemetry(report({
            extrapolationMs: [-40, 120], clockLatenessMs: [-15, 30],
            correctionSelf: [3, 50_000], inputLatencyMs: [-1, 40],
        }));

        expect(result.render.extrapolationMs).toEqual([-40, 120]);
        expect(result.render.clockLatenessMs).toEqual([-15, 30]);
        expect(result.render.correctionSelf).toEqual([3]);
        expect(result.render.inputLatencyMs).toEqual([40]);
    });
});

describe("ClientTelemetryRecorder (DODGEPOINT-32)", () => {
    function fakeMeter() {
        const records: Record<string, Array<[number, Record<string, unknown> | undefined]>> = {};
        const instrument = (name: string) => {
            records[name] = [];
            const write = (value: number, attributes?: Record<string, unknown>) => records[name].push([value, attributes]);
            return {add: write, record: write};
        };
        return {records, meter: {createCounter: instrument, createHistogram: instrument}};
    }

    it("публикует кадры, поправки по цели и участников битвы", () => {
        const {meter, records} = fakeMeter();
        const recorder = new ClientTelemetryRecorder(meter as any);

        recorder.record(report({
            frames: 300, framesJanky: 12, frameBuildMs: [4, 9],
            correctionSelf: [2], correctionOthers: [7, 80], battleHumans: 1, battleBots: 9,
        }));

        expect(records["client.frames"][0][0]).toBe(300);
        expect(records["client.frames.janky"][0][0]).toBe(12);
        expect(records["client.frame.build"].map(([v]) => v)).toEqual([4, 9]);
        expect(records["client.render.correction"].map(([v, a]) => [v, a?.target])).toEqual([[2, "self"], [7, "others"], [80, "others"]]);
        expect(records["client.battle.participants"].map(([v, a]) => [v, a?.kind])).toEqual([[1, "human"], [9, "bot"]]);
    });
});
