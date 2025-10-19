import { KafkaConnectClient } from "kafka-connect-client";
import { ConnectorManager, ConnectorManagerState, StoppedReason } from "../src";
import { AxiosResponse } from "axios";
import { delay } from "./delay";

describe("ConnectorManager", () => {
  let connectorManager: ConnectorManager;
  let kafkaConnectClient = new KafkaConnectClient();
  let connectorName = "test-connector";

  beforeEach(() => {
    connectorManager = new ConnectorManager(kafkaConnectClient, connectorName, {
      initialConfig: {},
      clusterHealthCheckOpts: {
        period: 2000,
      },
      healthCheckerOpts: {
        period: 3000,
      },
    });
  });

  it("Cluster is healthy after some errors and connector is already created before", async () => {
    const getClusterSpy = jest
      .spyOn(KafkaConnectClient.prototype, "getCluster")
      .mockRejectedValueOnce(new Error("Mock rejected error on getCluster"))
      .mockResolvedValueOnce(
        Promise.resolve({
          data: {},
        } as AxiosResponse)
      )
      .mockRejectedValueOnce(new Error("Mock rejected error on getCluster 2"));

    const getConnectorsSpy = jest
      .spyOn(KafkaConnectClient.prototype, "getConnectors")
      .mockResolvedValue(
        Promise.resolve({
          data: [connectorName],
        } as AxiosResponse)
      );

    connectorManager.observableError.subscribe((error) => {
      console.log("[Error]", error);
    });

    await connectorManager.start();

    expect(connectorManager.state).toEqual(ConnectorManagerState.Running);

    await delay(5000);

    expect(connectorManager.state).toEqual(ConnectorManagerState.Stopped);
    expect(connectorManager.stoppedReason).toEqual(
      StoppedReason.ClusterUnhealthy
    );

    const spys = [getClusterSpy, getConnectorsSpy];
    spys.forEach((spy) => spy.mockRestore());
  }, 20000);
});
