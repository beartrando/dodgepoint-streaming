import {WebSocket} from 'ws';
import * as streamingProto from "../../../contracts/proto/streaming";
import {injectTraceparent} from "@shared/otel";
import WebsocketSenderInterface from "../interfaces/websocket-sender.interface";
import SocketEncoding from "../enums/socket-encoding";
import StreamingMetrics, {messageType, WS_RESPONSE_TYPES} from "../../telemetry/streaming.metrics";

export class WebsocketSender implements WebsocketSenderInterface {
    constructor(
        protected readonly metrics?: StreamingMetrics,
    ) {
    }

    writeStream(
        ws: WebSocket,
        streamResponse: streamingProto.BattleResponse,
        encoding: SocketEncoding = SocketEncoding.PROTOBUF
    ): void {

        // logger.log(streamResponse);
        streamResponse.traceparent = injectTraceparent();

        const buffer =
            encoding === SocketEncoding.PROTOBUF
                ? streamingProto.BattleResponse.encode(streamResponse).finish()
                : JSON.stringify(streamResponse);

        const type = messageType(streamResponse, WS_RESPONSE_TYPES);

        if (ws.readyState === WebSocket.OPEN) {
            ws.send(buffer);
            this.metrics?.wsMessageSent(ws, type);
        } else {
            this.metrics?.wsMessageDropped(ws, type);
        }
    }
}

export default WebsocketSender;
