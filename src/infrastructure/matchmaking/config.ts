/** Связь streaming с очередью matchmaking. */
export const matchmakingQueueConfig = {
    /**
     * Как часто, с, сообщать matchmaking, какие игроки на связи (Touch).
     * Должно быть заметно меньше MATCHMAKING_QUEUE_TTL в matchmaking (90 с).
     */
    heartbeatInterval: Number(process.env.MATCHMAKING_QUEUE_HEARTBEAT ?? 30),
};

export default matchmakingQueueConfig;
