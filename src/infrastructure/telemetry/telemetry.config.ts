/** Параметры телеметрии streaming. */
export const telemetryConfig = {
    /** service.name, под которым публикуется телеметрия клиентов (front). */
    clientServiceName: process.env.CLIENT_TELEMETRY_SERVICE_NAME || "dodgepoint-front",
};

export default telemetryConfig;
