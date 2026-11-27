import * as streamingProto from "../../contracts/proto/streaming";
import {sanitizeClientTelemetry} from "./client-telemetry.recorder";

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

        expect(result.attributes).toEqual({platform: "android", app_version: "1.2.3+45"});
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

        expect(result.attributes).toEqual({platform: "unknown", app_version: "unknown"});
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
});
