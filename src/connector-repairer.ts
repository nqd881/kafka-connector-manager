import {
  ConnectorClient,
  ConnectorStateValue,
  KafkaConnectClient,
} from "kafka-connect-client";
import { BehaviorSubject, filter, Observable, Subscription } from "rxjs";
import { ConnectorHealth } from "./connector-health";
import { AsyncRetrier } from "observable-async-retrier";

export enum RepairConnectorAction {
  Restart = "restart",
  Resume = "resume",
}

export interface IRepairConnectorStrategy {
  whenConnectorUnhealthy(
    connectorHealth: ConnectorHealth
  ): RepairConnectorAction | null;
}

export abstract class RepairConnectorStrategy
  implements IRepairConnectorStrategy
{
  abstract whenConnectorUnhealthy(
    connectorHealth: ConnectorHealth
  ): RepairConnectorAction | null;
}

export type ConnectorRepairerOptions = {
  autoRepair: boolean;
  strategy: IRepairConnectorStrategy;
};

export type ConnectorRepairerOptionsInput = Partial<ConnectorRepairerOptions>;

export enum ConnectorRepairerState {
  Pending = "pending",
  Idle = "idle",
  Repairing = "repairing",
  Stopped = "stopped",
  Failed = "failed",
}

export class ConnectorRepairer {
  static readonly DEFAULT_OPTIONS: ConnectorRepairerOptions = {
    autoRepair: true,
    strategy: {
      whenConnectorUnhealthy: (connectorHealth) => {
        switch (connectorHealth.connectorState) {
          case ConnectorStateValue.RUNNING: {
            return RepairConnectorAction.Restart;
          }
          case ConnectorStateValue.RESTARTING: {
            return null;
          }
          case ConnectorStateValue.PAUSED: {
            return RepairConnectorAction.Resume;
          }
          case ConnectorStateValue.FAILED:
          case ConnectorStateValue.STOPPED:
          case ConnectorStateValue.UNASSIGNED: {
            return RepairConnectorAction.Restart;
          }
          default: {
            return RepairConnectorAction.Restart;
          }
        }
      },
    },
  };

  private options: ConnectorRepairerOptions;

  private connectorClient: ConnectorClient;

  private _state = new BehaviorSubject(ConnectorRepairerState.Pending);

  private _error = new BehaviorSubject<any>(null);

  private healthSubscription: Subscription | null = null;

  private repairRetrier: AsyncRetrier<unknown> | null = null;

  constructor(
    private kafkaConnectClient: KafkaConnectClient,
    private connectorName: string,
    private sourceConnectorHealth: Observable<ConnectorHealth>,
    options?: ConnectorRepairerOptionsInput
  ) {
    this.options = {
      ...ConnectorRepairer.DEFAULT_OPTIONS,
      ...options,
    };

    this.connectorClient = this.kafkaConnectClient.connector(
      this.connectorName
    );
  }

  get state() {
    return this._state.value;
  }

  get observableState() {
    return this._state.asObservable();
  }

  get error() {
    return this._error.value;
  }

  get observableError() {
    return this._error.asObservable().pipe(filter(Boolean));
  }

  isPending() {
    return this.state === ConnectorRepairerState.Pending;
  }

  isIdle() {
    return this.state === ConnectorRepairerState.Idle;
  }

  isRepairing() {
    return this.state === ConnectorRepairerState.Repairing;
  }

  isFailed() {
    return this.state === ConnectorRepairerState.Failed;
  }

  isStopped() {
    return this.state === ConnectorRepairerState.Stopped;
  }

  isRunning() {
    return this.isIdle() || this.isRepairing();
  }

  private createRepairFn(connectorHealth: ConnectorHealth) {
    const strategy = this.options.strategy;

    const repairAction = strategy.whenConnectorUnhealthy(connectorHealth);

    let repairFn: () => Promise<any> = async () => {};

    switch (repairAction) {
      case RepairConnectorAction.Restart: {
        repairFn = () =>
          this.connectorClient.restart({
            includeTasks: true,
          });
        break;
      }
      case RepairConnectorAction.Resume: {
        repairFn = () => this.connectorClient.resume();
        break;
      }
      default:
        break;
    }

    return repairFn;
  }

  private fail(error: any) {
    if (!this.isRepairing()) return;

    this._state.next(ConnectorRepairerState.Failed);
    this._error.next(error);
  }

  private async repair(connectorHealth: ConnectorHealth) {
    if (this.isRepairing()) return;

    if (connectorHealth.isHealthy()) return;

    this._state.next(ConnectorRepairerState.Repairing);

    this.repairRetrier = new AsyncRetrier(this.createRepairFn(connectorHealth));

    try {
      await this.repairRetrier.run();

      this._state.next(ConnectorRepairerState.Idle);
    } catch (error) {
      this.fail(error);
    } finally {
      this.repairRetrier = null;
    }
  }

  private startHealthMonitoring() {
    this.healthSubscription = this.sourceConnectorHealth.subscribe({
      next: async (connectorHealth) => {
        if (this.options.autoRepair) this.repair(connectorHealth);
      },
      error: (error) => {
        this.fail(error);
      },
    });
  }

  private stopHealthMonitoring() {
    this.healthSubscription?.unsubscribe();

    this.healthSubscription = null;
  }

  run() {
    if (!this.isPending() && !this.isStopped()) return;

    this._state.next(ConnectorRepairerState.Idle);

    this.startHealthMonitoring();
  }

  stop() {
    if (!this.isRunning()) return;

    this._state.next(ConnectorRepairerState.Stopped);

    this.stopHealthMonitoring();

    this.repairRetrier?.stop();
  }
}
