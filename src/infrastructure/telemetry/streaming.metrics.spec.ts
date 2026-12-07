import StreamingMetrics, {clientKind} from "./streaming.metrics";

jest.mock("@shared/otel", () => ({getMeter: jest.fn()}));

/** Fake meter: запоминает записи каждого инструмента по имени. */
function fakeMeter() {
    const records: Record<string, Array<[number, Record<string, unknown> | undefined]>> = {};
    const instrument = (name: string) => {
        records[name] = [];
        const write = (value: number, attributes?: Record<string, unknown>) => records[name].push([value, attributes]);
        return {add: write, record: write};
    };

    return {
        records,
        meter: {
            createCounter: instrument,
            createUpDownCounter: instrument,
            createHistogram: instrument,
            createObservableGauge: () => ({addCallback: jest.fn()}),
        },
    };
}

const socket = (bufferedAmount = 0) => ({bufferedAmount}) as any;

describe("StreamingMetrics (DODGEPOINT-31)", () => {
    it("тип клиента — только из известных значений", () => {
        expect(clientKind("bot")).toBe("bot");
        expect(clientKind(" Android ")).toBe("android");
        expect(clientKind("evil<script>")).toBe("unknown");
        expect(clientKind(null)).toBe("unknown");
    });

    it("отправка, буфер и потери сокета — с типом клиента", () => {
        const {meter, records} = fakeMeter();
        const metrics = new StreamingMetrics(meter as any);
        const bot = socket(300_000);
        const phone = socket(0);

        metrics.wsOpened(bot, "bot");
        metrics.wsOpened(phone, "android");
        metrics.wsMessageSent(bot, "battle");
        metrics.wsMessageDropped(phone, "battle");

        expect(records["streaming.ws.buffered"]).toEqual([[300_000, {client: "bot"}]]);
        expect(records["streaming.ws.sent"]).toEqual([[1, {type: "battle", client: "bot"}]]);
        expect(records["streaming.ws.send_dropped"]).toEqual([[1, {type: "battle", client: "android"}]]);
    });

    it("fan-out: сколько сокетов получило снимок за одну пересылку", () => {
        const {meter, records} = fakeMeter();
        const metrics = new StreamingMetrics(meter as any);

        metrics.forwardStarted();
        metrics.wsMessageSent(socket(), "battle");
        metrics.wsMessageSent(socket(), "battle");
        metrics.wsMessageSent(socket(), "pong");
        metrics.snapshotForwarded(1.5);

        metrics.forwardStarted();
        metrics.snapshotForwarded(0.1);

        expect(records["streaming.forward.fanout"].map(([value]) => value)).toEqual([2, 0]);
    });

    it("задержка снимка — относительно самого быстрого в битве; перезапуск engine сбрасывает базу", () => {
        const {meter, records} = fakeMeter();
        const metrics = new StreamingMetrics(meter as any);

        // приход − время мира: 1000, 1030, 990 (новый минимум), 1090
        metrics.engineSnapshot("b", 1, 50, 1050);
        metrics.engineSnapshot("b", 2, 100, 1130);
        metrics.engineSnapshot("b", 3, 150, 1140);
        metrics.engineSnapshot("b", 4, 200, 1290);
        // engine перезапустился: tick и время мира заново
        metrics.engineSnapshot("b", 1, 50, 5050);

        expect(records["streaming.engine.snapshot.delay"].map(([value]) => value)).toEqual([0, 30, 0, 100, 0]);
    });
});
