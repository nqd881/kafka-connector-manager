import { KafkaConnectClient } from "kafka-connect-client";
import { BehaviorSubject, map } from "rxjs";

export type ClusterHealthCheckOptions = {
  period: number;
};

export type ClusterHealthCheckOptionsInput = Partial<ClusterHealthCheckOptions>;

export enum ClusterHealth {
  Healthy = "healthy",
  Unhealthy = "unhealthy",
}

export enum ClusterHealthCheckState {
  Pending = "pending",
  Running = "running",
  Stopped = "stopped",
}

export class ClusterHealthCheck {
  public static readonly DEFAULT_OPTIONS: ClusterHealthCheckOptions = {
    period: 60 * 1000,
  };

  private options: ClusterHealthCheckOptions;

  private healthCheckInterval: NodeJS.Timeout | null = null;

  private _health = new BehaviorSubject<ClusterHealth | null>(null);

  private _state = new BehaviorSubject(ClusterHealthCheckState.Pending);

  constructor(
    private kafkaConnectClient: KafkaConnectClient,
    options?: ClusterHealthCheckOptionsInput
  ) {
    this.options = {
      ...ClusterHealthCheck.DEFAULT_OPTIONS,
      ...options,
    };
  }

  isPending() {
    return this.state === ClusterHealthCheckState.Pending;
  }

  isRunning() {
    return this.state === ClusterHealthCheckState.Running;
  }

  isStopped() {
    return this.state === ClusterHealthCheckState.Stopped;
  }

  get state() {
    return this._state.value;
  }

  get observableState() {
    return this._state.asObservable();
  }

  get health() {
    return this._health.value;
  }

  get observableHealth() {
    return this._health.asObservable();
  }

  get clusterIsHealthy() {
    return this._health
      .asObservable()
      .pipe(map((health) => health === ClusterHealth.Healthy));
  }

  private updateHealth(health: ClusterHealth) {
    if (!this.isRunning()) return;

    this._health.next(health);
  }

  check() {
    if (!this.isRunning()) return;

    this.kafkaConnectClient
      .getCluster()
      .then(() => {
        this.updateHealth(ClusterHealth.Healthy);
      })
      .catch(() => {
        this.updateHealth(ClusterHealth.Unhealthy);
      });
  }

  run() {
    if (this.isRunning()) return;

    this._state.next(ClusterHealthCheckState.Running);

    this.check();

    this.healthCheckInterval = setInterval(
      this.check.bind(this),
      this.options.period
    );
  }

  stop() {
    if (this.isStopped()) return;

    this._state.next(ClusterHealthCheckState.Stopped);

    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
      this.healthCheckInterval = null;
    }

    if (this._health) {
      this._health.next(null);
    }
  }
}
