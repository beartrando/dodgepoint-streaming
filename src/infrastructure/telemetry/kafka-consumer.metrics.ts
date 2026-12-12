import type {ManagedConsumer} from "@shared/kafka-manager";
import {getMeter, type Meter} from "@shared/otel";

type Observer = { observe(value: number, attributes?: Record<string, string>): void };

/**
 * Состояние Kafka consumer'ов (TASK-17, TASK-18), по топикам:
 * - kafka.consumer.running — 1 читает топик, 0 остановлен (основа алерта);
 * - kafka.consumer.restarts — сколько раз поднимали заново;
 * - kafka.consumer.last_message_age, с — сколько прошло с последней обработанной пачки
 *   (пока сообщений не было — ряда нет).
 */
export function observeConsumers(consumers: ManagedConsumer<any>[], meter: Meter = getMeter()): void {
    const gauge = (name: string, description: string, read: (consumer: ManagedConsumer<any>) => number | null) =>
        meter.createObservableGauge(name, {description}).addCallback((result: Observer) => {
            for (const consumer of consumers) {
                const value = read(consumer);

                if (value !== null) {
                    result.observe(value, {topic: consumer.topic});
                }
            }
        });

    gauge("kafka.consumer.running", "Consumer читает топик: 1 — да, 0 — нет", consumer => consumer.isRunning() ? 1 : 0);
    gauge("kafka.consumer.restarts", "Перезапуски consumer'а с запуска сервиса", consumer => consumer.restarts);
    gauge("kafka.consumer.last_message_age", "Секунд с последней обработанной пачки", consumer =>
        consumer.lastMessageAt === null ? null : (Date.now() - consumer.lastMessageAt) / 1000);
}

export default observeConsumers;
