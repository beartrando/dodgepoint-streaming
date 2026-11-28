import QueueHeartbeat from "./queue-heartbeat";
import MatchmakingClient from "../grpc/clients/matchmaking.client";
import BattleWebsocketsRegistry from "../websocket/registers/battle-websockets.registry";
import ProfileId from "../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../domain/battle/value-objects/battle-id.vo";

describe("QueueHeartbeat", () => {
    beforeEach(() => jest.useFakeTimers());
    afterEach(() => jest.useRealTimers());

    it("раз в interval сообщает matchmaking об игроках на связи", async () => {
        const registry = {
            presences: jest.fn().mockReturnValue([{profileId: new ProfileId("p1"), battleId: new BattleId("b1")}]),
        } as unknown as BattleWebsocketsRegistry;
        const matchmaking = {touch: jest.fn().mockResolvedValue(undefined)} as unknown as MatchmakingClient;
        const heartbeat = new QueueHeartbeat(registry, matchmaking, 30);

        heartbeat.start();
        await jest.advanceTimersByTimeAsync(30_000);
        heartbeat.stop();

        expect(matchmaking.touch).toHaveBeenCalledWith(expect.objectContaining({
            presences: [{battleId: "b1", profileId: "p1"}],
        }));
    });

    it("никого нет на связи — запрос не отправляется", async () => {
        const registry = {presences: jest.fn().mockReturnValue([])} as unknown as BattleWebsocketsRegistry;
        const matchmaking = {touch: jest.fn()} as unknown as MatchmakingClient;
        const heartbeat = new QueueHeartbeat(registry, matchmaking, 30);

        heartbeat.start();
        await jest.advanceTimersByTimeAsync(30_000);
        heartbeat.stop();

        expect(matchmaking.touch).not.toHaveBeenCalled();
    });
});
