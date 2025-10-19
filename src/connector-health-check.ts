import {
  ConnectorClient,
  ConnectorStatus,
  KafkaConnectClient,
} from "kafka-connect-client";
import { v4 as uuidv4 } from "uuid";
import { BehaviorSubject } from "rxjs";
import AsyncRetry from "async-retry";
import { AsyncRetrier } from "observable-async-retrier";
import { ConnectorHealth } from "./connector-health";

// Types
export type ConnectorHealthCheckId = string | number | symbol;

export type ConnectorHealthCheckOptions = {
  id?: ConnectorHealthCheckId;
  retryOptions?: AsyncRetry.Options;
};

export enum ConnectorHealthCheckState {
  Pending = "pending",
  Running = "running",
  Finished = "finished",
  Failed = "failed",
  Canceled = "canceled",
}

export type ConnectorHealthCheckResult = {
  id: ConnectorHealthCheckId;
  state: ConnectorHealthCheckState;
  connectorHealth: ConnectorHealth | null;
  error?: any;
};

export class ConnectorHealthCheck {
  static readonly DEFAULT_OPTIONS: ConnectorHealthCheckOptions = {};

  public readonly id: ConnectorHealthCheckId;

  private readonly connectorApi: ConnectorClient;
  private readonly options: ConnectorHealthCheckOptions;

  private connectorStatus: ConnectorStatus | null = null;
  private connectorHealth: ConnectorHealth | null = null;
  private errorInternal: any = null;

  private state$ = new BehaviorSubject<ConnectorHealthCheckState>(
    ConnectorHealthCheckState.Pending
  );

  private healthCheckRetrier: AsyncRetrier<void>;

  constructor(
    kafkaConnectClient: KafkaConnectClient,
    connectorName: string,
    options?: Partial<ConnectorHealthCheckOptions>
  ) {
    this.options = {
      ...ConnectorHealthCheck.DEFAULT_OPTIONS,
      ...options,
    };

    this.id = this.options.id ?? uuidv4();

    this.connectorApi = kafkaConnectClient.connector(connectorName);

    this.healthCheckRetrier = new AsyncRetrier(
      () => this.performHealthCheck(),
      this.options.retryOptions
    );
  }

  get state(): ConnectorHealthCheckState {
    return this.state$.value;
  }

  get observableState() {
    return this.state$.asObservable();
  }

  get error() {
    return this.errorInternal;
  }

  isPending() {
    return this.state === ConnectorHealthCheckState.Pending;
  }

  isRunning() {
    return this.state === ConnectorHealthCheckState.Running;
  }

  isFinished() {
    return this.state === ConnectorHealthCheckState.Finished;
  }

  isFailed() {
    return this.state === ConnectorHealthCheckState.Failed;
  }

  isCanceled() {
    return this.state === ConnectorHealthCheckState.Canceled;
  }

  async run(): Promise<ConnectorHealthCheckResult> {
    if (!this.isPending()) {
      throw new Error(
        "Cannot run a health check that is not in a pending state."
      );
    }

    this.state$.next(ConnectorHealthCheckState.Running);

    try {
      await this.healthCheckRetrier.run();
      this.markFinished();
    } catch (err) {
      this.markFailed(err);
    }

    return this.result();
  }

  cancel() {
    if (!this.isRunning()) return;

    this.state$.next(ConnectorHealthCheckState.Canceled);
    this.healthCheckRetrier.stop();
  }

  result(): ConnectorHealthCheckResult {
    return {
      id: this.id,
      state: this.state,
      connectorHealth: this.connectorHealth,
      error: this.errorInternal,
    };
  }

  private async performHealthCheck() {
    if (!this.isRunning()) return;

    const response = await this.connectorApi.getStatus();

    this.connectorStatus = response.data;
    this.connectorHealth = new ConnectorHealth(this.connectorStatus);
  }

  private markFinished() {
    if (!this.isRunning()) return;
    this.state$.next(ConnectorHealthCheckState.Finished);
  }

  private markFailed(error: any) {
    if (!this.isRunning()) return;

    this.state$.next(ConnectorHealthCheckState.Failed);
    this.errorInternal = error;
  }
}
