import PacketSequenceTracker from "./packet-sequence.tracker";

describe("PacketSequenceTracker", () => {
    it("first packet of a stream has no history", () => {
        const tracker = new PacketSequenceTracker();

        expect(tracker.observe("a", 1, 1000)).toEqual({missed: 0, reset: false, intervalMs: null});
    });

    it("counts skipped numbers and the arrival interval", () => {
        const tracker = new PacketSequenceTracker();

        tracker.observe("a", 1, 1000);
        expect(tracker.observe("a", 2, 1100)).toEqual({missed: 0, reset: false, intervalMs: 100});
        expect(tracker.observe("a", 5, 1250)).toEqual({missed: 2, reset: false, intervalMs: 150});
    });

    it("treats a number not above the previous one as a reset", () => {
        const tracker = new PacketSequenceTracker();

        tracker.observe("a", 10, 1000);
        expect(tracker.observe("a", 1, 1100)).toEqual({missed: 0, reset: true, intervalMs: 100});
        expect(tracker.observe("a", 2, 1200).missed).toBe(0);
    });

    it("unnumbered packets only measure intervals", () => {
        const tracker = new PacketSequenceTracker();

        tracker.observe("a", 3, 1000);
        expect(tracker.observe("a", 0, 1100)).toEqual({missed: 0, reset: false, intervalMs: 100});
        // номер последнего нумерованного пакета сохраняется
        expect(tracker.observe("a", 4, 1200).missed).toBe(0);
    });

    it("drops intervals longer than the limit (idle input)", () => {
        const tracker = new PacketSequenceTracker(1000);

        tracker.observe("a", 1, 1000);
        expect(tracker.observe("a", 2, 3000).intervalMs).toBeNull();
    });

    it("keeps streams independent", () => {
        const tracker = new PacketSequenceTracker();

        tracker.observe("a", 1, 1000);
        tracker.observe("b", 7, 1000);
        expect(tracker.observe("a", 2, 1100).missed).toBe(0);
        expect(tracker.observe("b", 9, 1100).missed).toBe(1);
    });

    it("forgets idle streams", () => {
        const tracker = new PacketSequenceTracker(1000, 10_000);

        tracker.observe("a", 1, 0);
        tracker.observe("b", 1, 20_000);

        expect(tracker.size).toBe(1);
        expect(tracker.observe("a", 5, 20_100).missed).toBe(0);
    });
});
