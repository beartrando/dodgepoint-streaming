import {WebSocket} from "ws";
import WebsocketDisconnectUseCase from "./websocket-disconnect";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleDisconnectUseCase from "../battle/battle-disconnect";
import BattleStartRegistry from "../../../infrastructure/websocket/registers/battle-start.registry";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";
import {TimerService} from "@shared/timer";

describe("WebsocketDisconnectUseCase", () => {
    it("по каждой битве сокета сообщает engine о разрыве и забывает его неотвеченные start", async () => {
        const ws = {readyState: WebSocket.CLOSED} as unknown as WebSocket;
        const profileId = new ProfileId("p1");
        const battleIds = [new BattleId("b1"), new BattleId("b2")];

        const registry = {
            getSocketContext: jest.fn().mockReturnValue({profileId, battleIds: new Set(battleIds)}),
            unregisterSocket: jest.fn(),
        } as unknown as BattleWebsocketsRegistry;
        const battleDisconnect = {execute: jest.fn().mockResolvedValue(undefined)} as unknown as BattleDisconnectUseCase;
        const starts = new BattleStartRegistry();

        starts.add(ws, profileId, new BattleId("b3"));

        await new WebsocketDisconnectUseCase(
            registry,
            battleDisconnect,
            {stop: jest.fn()} as unknown as TimerService<WebSocket, WebSocket>,
            starts,
        ).execute(ws);

        expect(battleDisconnect.execute).toHaveBeenCalledTimes(2);
        expect(starts.take("p1", "b3")).toEqual([]);
        expect(registry.unregisterSocket).toHaveBeenCalledWith(ws);
    });
});
