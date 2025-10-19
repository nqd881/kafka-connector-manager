import retry from "async-retry";
import {
  ConnectorClient,
  ConnectorConfig,
  KafkaConnectClient,
} from "kafka-connect-client";
import { isEqual, keys, pick } from "lodash";
import { AsyncRetrier } from "observable-async-retrier";
import { BehaviorSubject, filter, Observable, Subscription } from "rxjs";

export type ConnectorConfigComparison = (
  source: ConnectorConfig,
  current: ConnectorConfig
) => boolean;

export type ConnectorConfigSynchronizerOptions = {
  comparison: ConnectorConfigComparison;
  retryOptions?: retry.Options;
};

export type ConnectorConfigSynchronizerOptionsInput =
  Partial<ConnectorConfigSynchronizerOptions>;

export enum ConnectorConfigSynchronizerState {
  Pending = "pending",
  Idle = "idle",
  Syncing = "syncing",
  Stopped = "stopped",
  Failed = "failed",
}

export class ConnectorConfigSynchronizer {
  static readonly DEFAULT_OPTIONS: ConnectorConfigSynchronizerOptions = {
    comparison: (target, current) => {
      return isEqual(target, pick(current, keys(target)));
    },
  };

  private readonly connectorApi: ConnectorClient;
  private readonly options: ConnectorConfigSynchronizerOptions;

  private readonly synced$ = new BehaviorSubject(false);
  private readonly state$ = new BehaviorSubject(
    ConnectorConfigSynchronizerState.Pending
  );
  private readonly error$ = new BehaviorSubject<any>(null);
  private readonly syncTrigger$ = new BehaviorSubject<void>(undefined);
  private sourceConfig$: Observable<ConnectorConfig>;

  private sourceConfigSubscription?: Subscription;
  private syncedSubscription?: Subscription;
  private triggerSubscription?: Subscription;

  private syncRetrier?: AsyncRetrier<any>;

  private targetConfig: ConnectorConfig | null = null;
  private currentConfig: ConnectorConfig | null = null;

  constructor(
    kafkaConnectClient: KafkaConnectClient,
    connectorName: string,
    sourceConfig: Observable<ConnectorConfig>,
    options?: ConnectorConfigSynchronizerOptionsInput
  ) {
    this.options = {
      ...ConnectorConfigSynchronizer.DEFAULT_OPTIONS,
      ...options,
    };

    this.sourceConfig$ = sourceConfig;

    this.connectorApi = kafkaConnectClient.connector(connectorName);
  }

  get state() {
    return this.state$.value;
  }

  get observableState() {
    return this.state$.asObservable();
  }

  get synced() {
    return this.synced$.value;
  }

  get observableSynced() {
    return this.synced$.asObservable();
  }

  get error() {
    return this.error$.value;
  }

  get observableError() {
    return this.error$.asObservable().pipe(filter(Boolean));
  }

  isPending() {
    return this.state === ConnectorConfigSynchronizerState.Pending;
  }

  isIdle() {
    return this.state === ConnectorConfigSynchronizerState.Idle;
  }

  isSyncing() {
    return this.state === ConnectorConfigSynchronizerState.Syncing;
  }

  isStopped() {
    return this.state === ConnectorConfigSynchronizerState.Stopped;
  }

  isRunning() {
    return this.isIdle() || this.isSyncing();
  }

  async fetchConfig(): Promise<ConnectorConfig> {
    const res = await this.connectorApi.getConfig();
    return res.data;
  }

  start() {
    if (this.isRunning()) return;

    this.state$.next(ConnectorConfigSynchronizerState.Idle);

    this.observeSourceConfig();
    this.observeSyncStatus();
    this.listenToTrigger();

    this.triggerSync();
  }

  stop() {
    if (!this.isRunning()) return;

    this.state$.next(ConnectorConfigSynchronizerState.Stopped);

    this.sourceConfigSubscription?.unsubscribe();
    this.syncedSubscription?.unsubscribe();
    this.triggerSubscription?.unsubscribe();

    this.syncRetrier?.stop();

    this.sourceConfigSubscription = undefined;
    this.syncedSubscription = undefined;
    this.triggerSubscription = undefined;
    this.syncRetrier = undefined;
  }

  triggerSync() {
    this.syncTrigger$.next();
  }

  private observeSourceConfig() {
    this.sourceConfigSubscription = this.sourceConfig$.subscribe({
      next: (sourceConfig) => this.handleNewSourceConfig(sourceConfig),
      error: (err) => this.fail(err),
    });
  }

  private async handleNewSourceConfig(sourceConfig: ConnectorConfig) {
    if (!this.isRunning()) return;

    this.targetConfig = sourceConfig;

    try {
      this.currentConfig = await retry(() => this.fetchConfig(), {
        retries: 5,
      });

      const configMatches = this.options.comparison(
        this.targetConfig,
        this.currentConfig
      );

      this.synced$.next(configMatches);
    } catch (error) {
      this.fail(error);
    }
  }

  private observeSyncStatus() {
    this.syncedSubscription = this.synced$.subscribe({
      next: (synced) => {
        if (this.isRunning() && !synced) {
          this.triggerSync();
        }
      },
      error: (err) => this.fail(err),
    });
  }

  private listenToTrigger() {
    this.triggerSubscription = this.syncTrigger$.subscribe({
      next: async () => {
        if (!this.isIdle() || !this.targetConfig) return;

        this.state$.next(ConnectorConfigSynchronizerState.Syncing);

        this.syncRetrier = new AsyncRetrier(
          this.connectorApi.updateConfig.bind(
            this.connectorApi,
            this.targetConfig
          ),
          {
            retries: 5,
          }
        );

        try {
          await this.syncRetrier.run();

          this.state$.next(ConnectorConfigSynchronizerState.Idle);
          this.synced$.next(true);
        } catch (error) {
          this.fail(error);
        }
      },
      error: (err) => this.fail(err),
    });
  }

  private fail(error: any) {
    this.state$.next(ConnectorConfigSynchronizerState.Failed);
    this.error$.next(error);
  }
}
