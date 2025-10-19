import { ConnectorConfig, KafkaConnectClient } from "kafka-connect-client";
import { AsyncRetrier } from "observable-async-retrier";
import { BehaviorSubject, filter, Observable, Subscription } from "rxjs";

import {
  ConnectorConfigSynchronizer,
  ConnectorConfigSynchronizerOptionsInput,
} from "./connector-config-synchronizer";
import {
  ConnectorHealthChecker,
  ConnectorHealthCheckerOptionsInput,
} from "./connector-health-checker";
import {
  ConnectorRepairer,
  ConnectorRepairerOptionsInput,
} from "./connector-repairer";
import {
  ClusterHealth,
  ClusterHealthCheck,
  ClusterHealthCheckOptionsInput,
} from "./cluster-health-check";

export enum ConnectorManagerState {
  Pending = "pending",
  Running = "running",
  Stopped = "stopped",
}

export enum StoppedReason {
  ByUser = "by_user",
  ClusterUnhealthy = "cluster_unhealthy",
}

export type ConnectorManagerOptions = {
  healthCheckerOpts?: ConnectorHealthCheckerOptionsInput;
  repairerOpts?: ConnectorRepairerOptionsInput;
  synchronizerOpts?: ConnectorConfigSynchronizerOptionsInput;
  clusterHealthCheckOpts?: ClusterHealthCheckOptionsInput;
  initialConfig: ConnectorConfig;
};

export type ConnectorManagerOptionsInput = Partial<ConnectorManagerOptions> &
  Required<Pick<ConnectorManagerOptions, "initialConfig">>;

export class ConnectorManager {
  static readonly DEFAULT_OPTIONS: Partial<ConnectorManagerOptions> = {};

  private readonly options: ConnectorManagerOptions;
  private readonly config$: BehaviorSubject<ConnectorConfig>;
  private readonly state$ = new BehaviorSubject(ConnectorManagerState.Pending);
  private readonly error$ = new BehaviorSubject<any>(null);
  private errorSubscriptions: Subscription[] = [];

  private readonly configSynchronizer: ConnectorConfigSynchronizer;
  private readonly healthChecker: ConnectorHealthChecker;
  private readonly repairer: ConnectorRepairer;

  private readonly clusterHealthCheck: ClusterHealthCheck;
  private readonly clusterHealth$: Observable<ClusterHealth>;
  private clusterHealth: ClusterHealth;

  private stoppedReason$: StoppedReason | null = null;

  constructor(
    private readonly kafkaConnectClient: KafkaConnectClient,
    private readonly connectorName: string,
    options: ConnectorManagerOptionsInput
  ) {
    this.options = {
      ...ConnectorManager.DEFAULT_OPTIONS,
      ...options,
    };
    this.config$ = new BehaviorSubject(this.options.initialConfig);

    this.configSynchronizer = this.initConfigSynchronizer();
    this.healthChecker = this.initHealthChecker();
    this.repairer = this.initRepairer();
    this.clusterHealthCheck = this.initClusterHealthCheck();
    this.clusterHealth$ = this.clusterHealthCheck.observableHealth.pipe(
      filter(Boolean)
    );

    this.observeClusterHealth();
  }

  get state() {
    return this.state$.value;
  }

  get observableState() {
    return this.state$.asObservable();
  }

  get observableError() {
    return this.error$.asObservable();
  }

  get stoppedReason() {
    return this.stoppedReason$;
  }

  isPending() {
    return this.state === ConnectorManagerState.Pending;
  }

  isRunning() {
    return this.state === ConnectorManagerState.Running;
  }

  isStopped() {
    return this.state === ConnectorManagerState.Stopped;
  }

  updateConfig(config: ConnectorConfig) {
    this.config$.next(config);
  }

  async isConnectorExists(): Promise<boolean> {
    const { data: connectors } = await this.kafkaConnectClient.getConnectors();
    return connectors.includes(this.connectorName);
  }

  private run() {
    this.configSynchronizer.start();
    this.healthChecker.run();
    this.repairer.run();
    this.subscribeToErrors();

    this.state$.next(ConnectorManagerState.Running);
  }

  async start() {
    if (!this.isPending()) return;

    this.clusterHealthCheck.run();

    await this.ensureConnectorInitialized();

    this.run();
  }

  stop() {
    this._stop(StoppedReason.ByUser);
  }

  resume() {
    if (!this.isStopped()) return;

    this.run();
  }

  private _stop(reason: StoppedReason) {
    if (!this.isRunning()) return;

    this.configSynchronizer.stop();
    this.healthChecker.stop();
    this.repairer.stop();
    this.unsubscribeFromErrors();

    this.state$.next(ConnectorManagerState.Stopped);
    this.stoppedReason$ = reason;
  }

  private async ensureConnectorInitialized() {
    await this.waitUntilClusterHealthy();

    const exists = await new AsyncRetrier(this.isConnectorExists.bind(this), {
      retries: 4,
    }).run();
    if (!exists) {
      await this.kafkaConnectClient.createConnector(
        this.connectorName,
        this.options.initialConfig
      );
    }
  }

  private async waitUntilClusterHealthy(): Promise<void> {
    if (this.clusterHealth === ClusterHealth.Healthy) return;

    const resolver = Promise.withResolvers<void>();
    const sub = this.clusterHealth$.subscribe((health) => {
      if (health === ClusterHealth.Healthy) {
        sub.unsubscribe();
        resolver.resolve();
      }
    });

    await resolver.promise;
  }

  private observeClusterHealth() {
    this.clusterHealth$.subscribe({
      next: (health) => {
        this.clusterHealth = health;

        if (health === ClusterHealth.Healthy) {
          if (
            this.isStopped() &&
            this.stoppedReason$ === StoppedReason.ClusterUnhealthy
          ) {
            this.resume();
          }
        } else if (this.isRunning()) {
          this._stop(StoppedReason.ClusterUnhealthy);
        }
      },
      error: (err) => this.error$.next(err),
    });
  }

  private subscribeToErrors() {
    const sources = [
      this.configSynchronizer.observableError,
      this.repairer.observableError,
      this.healthChecker.observableError,
    ];

    for (const source of sources) {
      const sub = source.subscribe((err) => this.error$.next(err));
      this.errorSubscriptions.push(sub);
    }
  }

  private unsubscribeFromErrors() {
    this.errorSubscriptions.forEach((sub) => sub.unsubscribe());
    this.errorSubscriptions = [];
  }

  private initConfigSynchronizer(): ConnectorConfigSynchronizer {
    return new ConnectorConfigSynchronizer(
      this.kafkaConnectClient,
      this.connectorName,
      this.config$,
      this.options.synchronizerOpts
    );
  }

  private initHealthChecker(): ConnectorHealthChecker {
    return new ConnectorHealthChecker(
      this.kafkaConnectClient,
      this.connectorName,
      this.options.healthCheckerOpts
    );
  }

  private initRepairer(): ConnectorRepairer {
    return new ConnectorRepairer(
      this.kafkaConnectClient,
      this.connectorName,
      this.healthChecker.observableConnectorHealth.pipe(filter(Boolean)),
      this.options.repairerOpts
    );
  }

  private initClusterHealthCheck(): ClusterHealthCheck {
    return new ClusterHealthCheck(
      this.kafkaConnectClient,
      this.options.clusterHealthCheckOpts
    );
  }
}
