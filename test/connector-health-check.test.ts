import { AxiosResponse } from "axios";
import {
  ConnectorClient,
  ConnectorStatus,
  KafkaConnectClient,
} from "kafka-connect-client";
import { ConnectorHealthCheck, ConnectorHealthCheckState } from "../src";
import { unhealthyConnectorStatus } from "./mock";

describe("ConnectorHealthCheck", () => {
  let healthCheck: ConnectorHealthCheck;
  const kafkaConnectClient = new KafkaConnectClient();
  const connectorName = "test-connector";

  beforeEach(() => {
    // this healthcheck will take max 5s to finish
    healthCheck = new ConnectorHealthCheck(kafkaConnectClient, connectorName, {
      retryOptions: {
        retries: 3,
      },
    });
  });

  it("should initialize with pending state", () => {
    expect(healthCheck.state).toBe(ConnectorHealthCheckState.Pending);
  });

  it("should run the health check and finish successfully when connector is unhealthy", async () => {
    const spy = jest
      .spyOn(ConnectorClient.prototype, "getStatus")
      .mockResolvedValue({
        data: unhealthyConnectorStatus,
      } as AxiosResponse<ConnectorStatus>);

    const result = await healthCheck.run();

    expect(result.state).toBe(ConnectorHealthCheckState.Finished);
    expect(result.connectorHealth?.isHealthy()).toBe(false);

    spy.mockRestore();
  });

  it("should handle failure during health check", async () => {
    const error = new Error("Health check failed");

    const spy = jest
      .spyOn(ConnectorClient.prototype, "getStatus")
      .mockRejectedValue(error);

    const startTime = Date.now();

    const result = await healthCheck.run();

    const endTime = Date.now();

    expect(endTime - startTime).toBeGreaterThanOrEqual(7000); // should take at least 1s due to retries

    expect(spy).toHaveBeenCalledTimes(4);
    expect(result.error).toBe(error);
    expect(healthCheck.state).toBe(ConnectorHealthCheckState.Failed);
    expect(healthCheck.error).toBe(error);

    spy.mockRestore();
  }, 20000);

  it("should cancel the health check", async () => {
    const spy = jest
      .spyOn(ConnectorClient.prototype, "getStatus")
      .mockRejectedValue(new Error());

    const stateStream: ConnectorHealthCheckState[] = [];

    healthCheck.observableState.subscribe({
      next: (state) => {
        stateStream.push(state);
      },
    });

    setTimeout(() => {
      healthCheck.cancel();
    }, 1000);

    await healthCheck.run();

    expect(stateStream).toEqual([
      ConnectorHealthCheckState.Pending,
      ConnectorHealthCheckState.Running,
      ConnectorHealthCheckState.Canceled,
    ]);

    expect(healthCheck.state).toBe(ConnectorHealthCheckState.Canceled);

    spy.mockRestore();
  }, 60000);
});
