// SPDX-FileCopyrightText: 2026 Contributors to the CitrineOS Project
//
// SPDX-License-Identifier: Apache-2.0

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { type ILogObj, Logger } from 'tslog';
import type { WalletAuthorizationRepository } from '../../src/wallet/WalletAuthorizationRepository.js';
import { SuspendedEvGate } from '../../src/wallet/gates.js';

const { rpcCall, findOne, findByPk } = vi.hoisted(() => ({
  rpcCall: vi.fn(),
  findOne: vi.fn(),
  findByPk: vi.fn(),
}));

vi.mock('../../src/wallet/WalletRpcClient.js', () => ({
  RPC_TIMEOUT_MS: 10000,
  AmqpRpc: class {
    call = rpcCall;
  },
}));

vi.mock('@citrineos/dal', () => ({
  sequelize: {
    ChargingStation: { findOne },
    Connector: { findByPk },
    Evse: { findByPk: vi.fn() },
  },
}));

const STATION = 'A12H261844293';
const TX_ID = 'tx-61';

const frame = (eventType: string, chargingState?: string) => ({
  tenantId: 1,
  ocppConnectionName: STATION,
  protocol: 'ocpp2.0.1',
  action: 'TransactionEvent',
  parsed: true,
  payload: {
    eventType,
    transactionInfo: { transactionId: TX_ID, ...(chargingState ? { chargingState } : {}) },
  },
});

describe('SuspendedEvGate (OCPP 2.0.1 TransactionEvent frames)', () => {
  let gate: InstanceType<typeof SuspendedEvGate>;
  let dbChargingState: string;

  beforeEach(() => {
    vi.useFakeTimers();
    rpcCall.mockReset().mockResolvedValue({ action: 'Continue' });
    findOne.mockReset().mockResolvedValue({ id: 7 });
    findByPk.mockReset().mockResolvedValue({ connectorId: 1 });
    dbChargingState = 'SuspendedEV';
    gate = new SuspendedEvGate({
      channelManager: {},
      logger: new Logger<ILogObj>({ type: 'hidden' }),
      cache: { setIfNotExist: vi.fn().mockResolvedValue(true) },
      locationRepository: {},
      transactionEventRepository: {
        transaction: {
          readAllByQuery: vi.fn(async () => [
            {
              isActive: true,
              chargingState: dbChargingState,
              transactionId: TX_ID,
              connectorId: 3,
            },
          ]),
        },
      },
      authorizationRepository: {} as WalletAuthorizationRepository,
      ocppSender: {},
    });
  });

  afterEach(() => {
    gate.stop();
    vi.useRealTimers();
  });

  it('fires after the debounce when periodic frames omit chargingState', async () => {
    gate.onFrame(frame('Updated', 'SuspendedEV'));
    await vi.advanceTimersByTimeAsync(2_000);
    gate.onFrame(frame('Updated'));
    await vi.advanceTimersByTimeAsync(30_000);

    expect(rpcCall).toHaveBeenCalledTimes(1);
    expect(rpcCall).toHaveBeenCalledWith({
      tenantId: 1,
      stationId: STATION,
      evseId: 1,
      transactionId: TX_ID,
      connectorId: 1,
    });
  });

  it('cancels when the frame reports a different chargingState', async () => {
    gate.onFrame(frame('Updated', 'SuspendedEV'));
    gate.onFrame(frame('Updated', 'Charging'));
    await vi.advanceTimersByTimeAsync(30_000);

    expect(rpcCall).not.toHaveBeenCalled();
  });

  it('restarts the debounce when SuspendedEV returns after a resume', async () => {
    gate.onFrame(frame('Updated', 'SuspendedEV'));
    await vi.advanceTimersByTimeAsync(20_000);
    gate.onFrame(frame('Updated', 'Charging'));
    gate.onFrame(frame('Updated', 'SuspendedEV'));
    await vi.advanceTimersByTimeAsync(20_000);
    expect(rpcCall).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(10_000);
    expect(rpcCall).toHaveBeenCalledTimes(1);
  });

  it('cancels when the transaction ends', async () => {
    gate.onFrame(frame('Updated', 'SuspendedEV'));
    gate.onFrame(frame('Ended'));
    await vi.advanceTimersByTimeAsync(30_000);

    expect(rpcCall).not.toHaveBeenCalled();
  });

  it('does not fire when the persisted row has left SuspendedEV', async () => {
    gate.onFrame(frame('Updated', 'SuspendedEV'));
    dbChargingState = 'Charging';
    await vi.advanceTimersByTimeAsync(30_000);

    expect(rpcCall).not.toHaveBeenCalled();
  });
});
