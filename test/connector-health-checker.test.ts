import {
  ConnectorClient,
  ConnectorStatus,
  KafkaConnectClient,
} from "kafka-connect-client";
import { ConnectorHealthChecker } from "../src";
import { unhealthyConnectorStatus } from "./mock";
import { AxiosResponse } from "axios";

jest.useFakeTimers();
jest.spyOn(global, "setTimeout");
jest.spyOn(global, "setInterval");

describe("ConnectorHealthChecker", () => {
  let healthChecker: ConnectorHealthChecker;
  let kafkaConnectClient = new KafkaConnectClient();
  let connectorName = "test-connector";

  beforeEach(() => {
    healthChecker = new ConnectorHealthChecker(
      kafkaConnectClient,
      connectorName,
      {
        period: 6000,
        retryOptsPerCheck: {
          retries: 2,
        },
      }
    );
  });

  it("init", async () => {
    let times = 0;

    const spy = jest
      .spyOn(ConnectorClient.prototype, "getStatus")
      .mockImplementation(() => {
        times++;
        if (times < 3) {
          return Promise.reject(new Error("Test error"));
        }

        times = 0;

        return Promise.resolve({
          data: unhealthyConnectorStatus,
        } as AxiosResponse<ConnectorStatus>);
      });

    // healthChecker.observableState.subscribe((state) => {
    //   console.log(state);
    // });

    healthChecker.observableConnectorHealth.subscribe((health) => {
      console.log(health);
    });

    setTimeout(() => {
      healthChecker.stop();
    }, 22000);

    healthChecker.run();

    await jest.runOnlyPendingTimersAsync();

    expect(healthChecker.tick).toEqual(4);

    spy.mockRestore();
  }, 60000);
});
