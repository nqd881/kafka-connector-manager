import {
  ConnectorClient,
  ConnectorStateValue,
  ConnectorStatus,
  TaskStateValue,
} from "kafka-connect-client";

export const unhealthyConnectorStatus: ConnectorStatus = {
  name: "test-connector",
  connector: {
    state: ConnectorStateValue.FAILED,
    worker_id: "worker-1",
  },
  tasks: [
    { id: "task-0", state: TaskStateValue.FAILED, worker_id: "worker-1" },
  ],
};

export const healthyConnectorStatus: ConnectorStatus = {
  name: "test-connector",
  connector: {
    state: ConnectorStateValue.RUNNING,
    worker_id: "worker-1",
  },
  tasks: [
    { id: "task-0", state: TaskStateValue.RUNNING, worker_id: "worker-1" },
  ],
};
