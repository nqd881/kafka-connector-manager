import {
  ConnectorStateValue,
  ConnectorStatus,
  TaskStateValue,
} from "kafka-connect-client";

export class ConnectorHealth {
  constructor(public readonly connectorStatus: ConnectorStatus) {}

  get connectorState() {
    return this.connectorStatus.connector.state;
  }

  isHealthy() {
    const connectorIsRunningOrRestarting =
      this.connectorState === ConnectorStateValue.RUNNING ||
      this.connectorState === ConnectorStateValue.RESTARTING;

    const allTasksIsRunningOrRestarting = this.connectorStatus.tasks.every(
      (task) =>
        task.state === TaskStateValue.RUNNING ||
        task.state === TaskStateValue.RESTARTING
    );

    return connectorIsRunningOrRestarting && allTasksIsRunningOrRestarting;
  }
}
