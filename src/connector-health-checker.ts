import { KafkaConnectClient } from "kafka-connect-client";
import { BehaviorSubject, filter, Observer } from "rxjs";
import { ConnectorHealth } from "./connector-health";
import {
  ConnectorHealthCheck,
  ConnectorHealthCheckResult,
} from "./connector-health-check";
import AsyncRetry from "async-retry";

export type ConnectorHealthCheckerOptions = {
  period: number;
  retryOptsPerCheck?: AsyncRetry.Options;
};

export type ConnectorHealthCheckerOptionsInput =
  Partial<ConnectorHealthCheckerOptions>;

export enum ConnectorHealthCheckerState {
  Pending = "pending",
  Running = "running",
  Stopped = "stopped",
}

export class ConnectorHealthChecker {
  static readonly DEFAULT_OPTIONS: ConnectorHealthCheckerOptions = {
    period: 30000,
  };

  private options: ConnectorHealthCheckerOptions;

  private state$ = new BehaviorSubject(ConnectorHealthCheckerState.Pending);

  private connectorHealth$ = new BehaviorSubject<ConnectorHealth | null>(null);

  private error$ = new BehaviorSubject<any>(null);

  private tick$ = new BehaviorSubject<number>(0);

  private healthCheck: ConnectorHealthCheck | null = null;

  private healthCheckInterval: NodeJS.Timeout | null = null;

  constructor(
    private kafkaConnectClient: KafkaConnectClient,
    private connectorName: string,
    options?: ConnectorHealthCheckerOptionsInput
  ) {
    this.options = {
      ...ConnectorHealthChecker.DEFAULT_OPTIONS,
      ...options,
    };
  }

  get state() {
    return this.state$.value;
  }

  get observableState() {
    return this.state$.asObservable();
  }

  get connectorHealth() {
    return this.connectorHealth$.value;
  }

  get observableConnectorHealth() {
    return this.connectorHealth$.asObservable();
  }

  get error() {
    return this.error$.value;
  }

  get observableError() {
    return this.error$.asObservable().pipe(filter(Boolean));
  }

  get tick() {
    return this.tick$.value;
  }

  get observableTick() {
    return this.tick$.asObservable().pipe(filter((tick) => tick > 0));
  }

  isPending() {
    return this.state === ConnectorHealthCheckerState.Pending;
  }

  isRunning() {
    return this.state === ConnectorHealthCheckerState.Running;
  }

  isStopped() {
    return this.state === ConnectorHealthCheckerState.Stopped;
  }

  private createHealthCheck() {
    return new ConnectorHealthCheck(
      this.kafkaConnectClient,
      this.connectorName,
      {
        retryOptions: this.options.retryOptsPerCheck,
      }
    );
  }

  private onHealthCheckResult(result: ConnectorHealthCheckResult) {
    if (!this.isRunning()) return;

    if (this.healthCheck && result.id === this.healthCheck.id) {
      this.connectorHealth$.next(result.connectorHealth);
    }
  }

  private cancelHealthCheck() {
    if (this.healthCheck) {
      this.healthCheck.cancel();
      this.healthCheck = null;
    }
  }

  private nextTick() {
    this.tick$.next(this.tick$.value + 1);
  }

  private async runNextHealthCheck() {
    this.nextTick();

    this.cancelHealthCheck();

    this.healthCheck = this.createHealthCheck();

    this.healthCheck
      .run()
      .then(this.onHealthCheckResult.bind(this))
      .catch((error) => {
        this.error$.next(error);
      });
  }

  private clearHealthCheckInterval() {
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
      this.healthCheckInterval = null;
    }
  }

  private setHealthCheckInterval() {
    this.clearHealthCheckInterval();

    this.healthCheckInterval = setInterval(
      this.runNextHealthCheck.bind(this),
      this.options.period
    );
  }

  run() {
    if (this.isRunning()) return;

    this.state$.next(ConnectorHealthCheckerState.Running);

    this.runNextHealthCheck();

    this.setHealthCheckInterval();
  }

  stop() {
    if (!this.isRunning()) return;

    this.state$.next(ConnectorHealthCheckerState.Stopped);

    this.cancelHealthCheck();

    this.clearHealthCheckInterval();

    this.connectorHealth$.next(null);
  }
}
