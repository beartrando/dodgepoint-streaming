import {WebSocket} from "ws";
import * as engineProto from "../../../contracts/proto/engine";
import * as battleProto from "../../../contracts/proto/battle";
import BattleStartUseCase from "./battle-start";
import BattleStartResultUseCase from "./battle-start-result";
import BattleStartRegistry from "../../../infrastructure/websocket/registers/battle-start.registry";
import BattleWebsocketsRegistry from "../../../infrastructure/websocket/registers/battle-websockets.registry";
import BattleWebsocketSender from "../../../infrastructure/websocket/senders/battle-websocket.sender";
import GrpcStreamService from "../../../infrastructure/grpc-stream/service";
import ProfileId from "../../../domain/profile/value-objects/profile-id.vo";
import BattleId from "../../../domain/battle/value-objects/battle-id.vo";

function build() {
    const write = jest.fn();
    const grpcStream = {stream: {write}} as unknown as GrpcStreamService<engineProto.BattleRequest>;
    const starts = new BattleStartRegistry();
    const registry = {subscribeBattle: jest.fn()} as unknown as BattleWebsocketsRegistry;
    const sender = {sendStartResult: jest.fn()} as unknown as BattleWebsocketSender;

    return {
        write,
        starts,
        registry,
        sender,
        start: new BattleStartUseCase(grpcStream, starts),
        result: new BattleStartResultUseCase(starts, registry, sender),
    };
}

const ws = {} as WebSocket;
const P1 = new ProfileId("p1");

describe("BattleStart", () => {
    it("уходит в engine от имени игрока сокета", async () => {
        const {start, write} = build();

        await start.execute(ws, P1, {battleId: "b1"});

        expect(write).toHaveBeenCalledWith(expect.objectContaining({
            start: {battleId: "b1", profileId: "p1", type: battleProto.ParticipantType.PARTICIPANT_TYPE_UNSPECIFIED},
        }));
    });

    it("TASK-84: тип участника (бот) уходит в engine", async () => {
        const {start, write} = build();

        await start.execute(ws, P1, {battleId: "b1", type: battleProto.ParticipantType.PARTICIPANT_TYPE_BOT});

        expect(write).toHaveBeenCalledWith(expect.objectContaining({
            start: {battleId: "b1", profileId: "p1", type: battleProto.ParticipantType.PARTICIPANT_TYPE_BOT},
        }));
    });

    it("принят — сокет подписывается на снимки и получает accepted", async () => {
        const {start, result, registry, sender} = build();

        await start.execute(ws, P1, {battleId: "b1"});
        result.execute({battleId: "b1", profileId: "p1", accepted: true});

        expect(registry.subscribeBattle).toHaveBeenCalledWith(ws, new BattleId("b1"));
        expect(sender.sendStartResult).toHaveBeenCalledWith(ws, "b1", true);
    });

    it("отклонён — без подписки, клиенту accepted=false", async () => {
        const {start, result, registry, sender} = build();

        await start.execute(ws, P1, {battleId: "b1"});
        result.execute({battleId: "b1", profileId: "p1", accepted: false});

        expect(registry.subscribeBattle).not.toHaveBeenCalled();
        expect(sender.sendStartResult).toHaveBeenCalledWith(ws, "b1", false);
    });

    it("ответ без ожидающего сокета (или повторный) ничего не делает", () => {
        const {result, registry, sender} = build();

        result.execute({battleId: "b1", profileId: "p1", accepted: true});

        expect(registry.subscribeBattle).not.toHaveBeenCalled();
        expect(sender.sendStartResult).not.toHaveBeenCalled();
    });

    it("start без battleId игнорируется", async () => {
        const {start, write, starts} = build();

        await start.execute(ws, P1, {battleId: ""});

        expect(write).not.toHaveBeenCalled();
        expect(starts.size()).toBe(0);
    });

    it("неотвеченные start забываются через ttl", () => {
        const starts = new BattleStartRegistry(10_000);
        const other = {} as WebSocket;

        starts.add(ws, P1, new BattleId("b1"), 0);
        starts.add(other, new ProfileId("p2"), new BattleId("b1"), 10_000);

        expect(starts.take("p1", "b1")).toEqual([]);
        expect(starts.take("p2", "b1")).toEqual([other]);
    });
});
