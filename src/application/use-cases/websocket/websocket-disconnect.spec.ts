import {WebSocket} from "ws";
import WebsocketDisconnectUseCase from "./websocket-disconnect";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleDisconnectUseCase from "../battle/battle-disconnect";
import MatchmakingClient from "../../../infrastructure/grpc/clients/matchmaking.client";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";
import {TimerService} from "@shared/timer";

describe("WebsocketDisconnectUseCase", () => {
    it("по каждой битве сокета сообщает engine о разрыве и уводит игрока из очереди matchmaking", async () => {
        const ws = {readyState: WebSocket.CLOSED} as unknown as WebSocket;
        const profileId = new ProfileId("p1");
        const battleIds = [new BattleId("b1"), new BattleId("b2")];

        const registry = {
            getSocketContext: jest.fn().mockReturnValue({profileId, battleIds: new Set(battleIds)}),
            unregisterSocket: jest.fn(),
        } as unknown as BattleWebsocketsRegistry;
        const battleDisconnect = {execute: jest.fn().mockResolvedValue(undefined)} as unknown as BattleDisconnectUseCase;
        const matchmaking = {leave: jest.fn().mockResolvedValue(undefined)} as unknown as MatchmakingClient;
        const timer = {stop: jest.fn()} as unknown as TimerService<WebSocket, WebSocket>;

        await new WebsocketDisconnectUseCase(registry, battleDisconnect, timer, matchmaking).execute(ws);

        expect(battleDisconnect.execute).toHaveBeenCalledTimes(2);
        expect((matchmaking.leave as jest.Mock).mock.calls.map(([r]) => [r.battleId, r.profileId])).toEqual([
            ["b1", "p1"],
            ["b2", "p1"],
        ]);
        expect(registry.unregisterSocket).toHaveBeenCalledWith(ws);
    });

    it("ошибка matchmaking не мешает снять сокет с регистрации", async () => {
        const ws = {readyState: WebSocket.CLOSED} as unknown as WebSocket;
        const registry = {
            getSocketContext: jest.fn().mockReturnValue({profileId: new ProfileId("p1"), battleIds: new Set([new BattleId("b1")])}),
            unregisterSocket: jest.fn(),
        } as unknown as BattleWebsocketsRegistry;

        await new WebsocketDisconnectUseCase(
            registry,
            {execute: jest.fn().mockResolvedValue(undefined)} as unknown as BattleDisconnectUseCase,
            {stop: jest.fn()} as unknown as TimerService<WebSocket, WebSocket>,
            {leave: jest.fn().mockRejectedValue(new Error("down"))} as unknown as MatchmakingClient,
        ).execute(ws);

        expect(registry.unregisterSocket).toHaveBeenCalledWith(ws);
    });
});
