import {createProducer, KafkaConfig, KafkaProducer, ManagedConsumer} from "@shared/kafka-manager";
import logger from "@shared/logger";
import observeConsumers from "../telemetry/kafka-consumer.metrics";
import MessageConsumerHandlerInterface from "./interfaces/message-consumer-handler.interface";
import MessageConsumerInterface from "./interfaces/message-consumer.interface";

export class MessageService {

    private producer?: KafkaProducer;
    private readonly consumers: MessageConsumerInterface<any>[] = [];
    private running: ManagedConsumer<any>[] = [];

    constructor(
        private readonly config: KafkaConfig,
    ) {
    }

    /** Ждёт Kafka: каждый consumer повторяет запуск сам и сам поднимается после падений. */
    async start(): Promise<void> {
        this.running = this.consumers.map(consumer => new ManagedConsumer(
            {
                ...this.config,
                groupId: `${this.config.groupId}-${consumer.topic}`,
            },
            consumer,
        ));
        observeConsumers(this.running);

        for (const consumer of this.running) {
            await consumer.start();
        }

        logger.info("✅ Kafka initialized");
    }

    async stop(): Promise<void> {
        await Promise.all(this.running.map(consumer => consumer.stop()));

        if (this.producer) {
            await this.producer.disconnect();
        }
    }

    async getProducer(): Promise<KafkaProducer> {
        if (!this.producer) {
            this.producer = await createProducer(this.config);
        }

        return this.producer;
    }

    /** Все consumer'ы сервиса состоят в группах и читают свои топики (TASK-18). */
    consumersRunning(): boolean {
        return this.running.length === this.consumers.length
            && this.running.every(consumer => consumer.isRunning());
    }

    async check(): Promise<boolean> {
        if (!this.consumersRunning()) {
            logger.warn(
                {stopped: this.running.filter(consumer => !consumer.isRunning()).map(consumer => consumer.topic)},
                "Kafka consumers are not running",
            );
            return false;
        }

        try {
            const producer = await this.getProducer();

            // await producer.send('healthcheck', [{value: 'ping'}]);
            await producer.send('healthcheck', 'ping');

            return true;
        } catch (err) {
            logger.error("Kafka health check failed", err);
            return false;
        }
    }

    addConsumer(topic: string, handler: MessageConsumerHandlerInterface<any>): void {
        const consumer: MessageConsumerInterface<any> = {topic, handler};
        this.consumers.push(consumer);
    }
}

export default MessageService;
