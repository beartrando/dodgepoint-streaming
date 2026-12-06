/**
 * Обработчик пачки сообщений одной партиции Kafka (в порядке offset'ов).
 */
export interface MessageConsumerHandlerInterface<TMessage> {
    (
        topic: string,
        partition: number,
        messages: TMessage[],
    ): Promise<void>;
}

export default MessageConsumerHandlerInterface;
