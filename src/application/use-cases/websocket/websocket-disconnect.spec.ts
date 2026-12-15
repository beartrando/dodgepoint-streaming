import {WebSocket} from "ws";
import {StateStore} from "@shared/state-store";
import WebsocketDisconnectUseCase from "./websocket-disconnect";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleDisconnectUseCase from "../battle/battle-disconnect";
import BattleStartRegistry from "../../../infrastructure/websocket/registers/battle-start.registry";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";
import SocketEncoding from "../../../infrastructure/websocket/enums/socket-encoding";
import SocketContext from "../../../infrastructure/websocket/types/socket-context";
import {TimerService} from "@shared/timer";

jest.mock("@shared/logger", () => ({
    __esModule: true,
    default: {log: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn()},
}));

const P1 = new ProfileId("p1");
const B1 = new BattleId("b1");
const B2 = new BattleId("b2");
const socket = () => ({readyState: WebSocket.CLOSED, close: jest.fn()} as unknown as WebSocket);
const encoding = Object.values(SocketEncoding)[0] as SocketEncoding;

describe("WebsocketDisconnectUseCase (TASK-52)", () => {
    let registry: BattleWebsocketsRegistry;
    let starts: BattleStartRegistry;
    let sent: Array<[string, string]>;
    let useCase: WebsocketDisconnectUseCase;

    const connect = (ws: WebSocket, profileId: ProfileId, ...battles: BattleId[]) => {
        registry.registerSocket(ws, profileId, encoding);
        battles.forEach(battleId => registry.subscribeBattle(ws, battleId));
    };

    beforeEach(() => {
        registry = new BattleWebsocketsRegistry(new StateStore<WebSocket, SocketContext>(), new StateStore<string, Set<WebSocket>>());
        starts = new BattleStartRegistry();
        sent = [];
        const battleDisconnect = {
            execute: jest.fn(async (profileId: ProfileId, battleId: BattleId) => void sent.push([profileId.value, battleId.value])),
        } as unknown as BattleDisconnectUseCase;

        useCase = new WebsocketDisconnectUseCase(
            registry,
            battleDisconnect,
            {stop: jest.fn()} as unknown as TimerService<WebSocket, WebSocket>,
            starts,
        );
    });

    it("по каждой битве сокета — BattleDisconnect, неотвеченные start забыты, сокет снят", async () => {
        const ws = socket();
        connect(ws, P1, B1, B2);
        starts.add(ws, P1, new BattleId("b3"));

        await useCase.execute(ws);

        expect(sent).toEqual([["p1", "b1"], ["p1", "b2"]]);
        expect(starts.take("p1", "b3")).toEqual([]);
        expect(registry.getSocketContext(ws)).toBeUndefined();
    });

    it("error и close одного сокета (в том числе одновременно) — одно отключение", async () => {
        const ws = socket();
        connect(ws, P1, B1);

        await Promise.all([useCase.execute(ws), useCase.execute(ws)]);
        await useCase.execute(ws);

        expect(sent).toEqual([["p1", "b1"]]);
    });

    it("у игрока в битве живой второй сокет (переподключился) — закрытие старого не отключает", async () => {
        const old = socket();
        const fresh = socket();
        connect(old, P1, B1);
        connect(fresh, P1, B1);

        await useCase.execute(old);
        expect(sent).toEqual([]);

        await useCase.execute(fresh);
        expect(sent).toEqual([["p1", "b1"]]);
    });

    it("второй сокет другого игрока в той же битве не мешает отключению", async () => {
        const mine = socket();
        connect(mine, P1, B1);
        connect(socket(), new ProfileId("p2"), B1);

        await useCase.execute(mine);

        expect(sent).toEqual([["p1", "b1"]]);
    });
});
