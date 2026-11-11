// SPDX-FileCopyrightText: 2026 Contributors to the CitrineOS Project
//
// SPDX-License-Identifier: Apache-2.0

// Contract tests for the points where the wallet fork plugs into upstream CitrineOS.
// Each one fails when an upstream rebase moves the seam instead of letting the wallet
// boot green and silently stop gating (no frames, no override, no re-subscribe).

import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { asValue, createContainer } from 'awilix';
import { type ILogObj, Logger } from 'tslog';
import { SequelizeAuthorizationRepository } from '@citrineos/dal';
import { RabbitMQChannelManager, RabbitMqRouterReceiver } from '@citrineos/ocpp';
import {
  FrameDirection,
  FrameEventSchema,
  MessageOrigin,
  MessageTypeId,
  MessagesEventKind,
  type MessagesEvent,
  OCPPVersion,
  messagesEventRoutingKey,
} from '@citrineos/types';
import { GATE_BINDINGS, type GateFrameEvent } from '../../src/wallet/gates.js';
import { onBrokerReconnect } from '../../src/wallet/reconnect.js';
import {
  assertRouterInstanceIdentifier,
  assertRouterReceiver,
} from '../../src/wallet/routerGuard.js';
import { WalletAuthorizationRepository } from '../../src/wallet/WalletAuthorizationRepository.js';

const logger = new Logger<ILogObj>({ type: 'hidden' });

const inboundFrame = (action: string): MessagesEvent =>
  FrameEventSchema.parse({
    tenantId: 1,
    ocppConnectionName: 'CP-1',
    timestamp: new Date(0).toISOString(),
    kind: MessagesEventKind.Frame,
    direction: FrameDirection.Inbound,
    correlationId: 'c-1',
    origin: MessageOrigin.ChargingStation,
    type: MessageTypeId.Call,
    action,
    protocol: OCPPVersion.OCPP1_6,
    raw: '[2,"c-1","StatusNotification",{}]',
    payload: { connectorId: 1, status: 'Preparing' },
    parsed: true,
  });

describe('wallet upstream seams', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  describe('gates ↔ messages exchange', () => {
    it.each(['StatusNotification', 'TransactionEvent'])(
      'binds the routing key upstream publishes for inbound %s frames',
      (action) => {
        expect(GATE_BINDINGS).toContain(messagesEventRoutingKey(inboundFrame(action)));
      },
    );

    it('reads only fields the upstream frame event carries', () => {
      const frame = inboundFrame('StatusNotification');
      const gateView: GateFrameEvent = frame as GateFrameEvent;
      for (const field of [
        'tenantId',
        'ocppConnectionName',
        'protocol',
        'action',
        'parsed',
        'payload',
      ] as const) {
        expect(gateView[field], field).toBeDefined();
      }
    });
  });

  describe('Authorization stub-row decorator', () => {
    it('overrides the methods the upstream auth handlers call', () => {
      for (const method of ['readAllByQuerystring', 'readOnlyOneByQuerystring'] as const) {
        expect(typeof SequelizeAuthorizationRepository.prototype[method]).toBe('function');
        expect(
          Object.prototype.hasOwnProperty.call(WalletAuthorizationRepository.prototype, method),
        ).toBe(true);
      }
    });

    it('stub-creates an Accepted row for an unknown idToken through _readOrCreateByQuery', async () => {
      vi.spyOn(
        SequelizeAuthorizationRepository.prototype,
        'readOnlyOneByQuerystring',
      ).mockResolvedValue(undefined);
      const repo = Object.create(
        WalletAuthorizationRepository.prototype,
      ) as WalletAuthorizationRepository;
      const stub = { id: 7, idTokenType: 'ISO14443', status: 'Accepted' };
      const readOrCreate = vi.fn().mockResolvedValue([stub, true]);
      Object.assign(repo, { logger, _readOrCreateByQuery: readOrCreate });

      await expect(repo.readOnlyOneByQuerystring(1, { idToken: 'AABBCCDD' })).resolves.toBe(stub);
      expect(readOrCreate).toHaveBeenCalledWith(
        1,
        expect.objectContaining({
          where: { idToken: 'AABBCCDD' },
          defaults: expect.objectContaining({ status: 'Accepted' }),
        }),
      );
    });
  });

  describe('router guard', () => {
    const containerWith = (registrations: Record<string, unknown>) => {
      const container = createContainer();
      for (const [name, value] of Object.entries(registrations)) {
        container.register(name, asValue(value));
      }
      return container;
    };

    it('refuses a missing or blank instanceIdentifier', () => {
      for (const instanceIdentifier of [undefined, '  ']) {
        expect(() =>
          assertRouterInstanceIdentifier(
            containerWith({ config: { messageBroker: { amqp: { instanceIdentifier } } } }),
          ),
        ).toThrow(/instanceIdentifier/);
      }
      expect(() =>
        assertRouterInstanceIdentifier(
          containerWith({
            config: { messageBroker: { amqp: { instanceIdentifier: 'router-0' } } },
          }),
        ),
      ).not.toThrow();
    });

    it('accepts only the upstream RabbitMqRouterReceiver as routerHandler', () => {
      const receiver = Object.create(RabbitMqRouterReceiver.prototype);
      expect(() => assertRouterReceiver(containerWith({ routerHandler: receiver }))).not.toThrow();
      expect(() => assertRouterReceiver(containerWith({ routerHandler: {} }))).toThrow(
        /RabbitMqRouterReceiver/,
      );
    });
  });

  describe('broker reconnect', () => {
    it('upstream channel manager still exposes its connection manager', () => {
      expect(typeof RabbitMQChannelManager.prototype.getConnectionManager).toBe('function');
    });

    it('re-subscribes on every connected event, retries a failure, and detaches on dispose', async () => {
      vi.useFakeTimers();
      const connection = new EventEmitter();
      const resubscribe = vi
        .fn<() => Promise<void>>()
        .mockRejectedValueOnce(new Error('channel not ready'))
        .mockResolvedValue(undefined);
      const dispose = onBrokerReconnect(
        { getConnectionManager: () => connection },
        logger,
        'test',
        resubscribe,
      );

      connection.emit('connected');
      await vi.advanceTimersByTimeAsync(0);
      expect(resubscribe).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(1_000);
      expect(resubscribe).toHaveBeenCalledTimes(2);

      connection.emit('connected');
      await vi.advanceTimersByTimeAsync(0);
      expect(resubscribe).toHaveBeenCalledTimes(3);

      dispose();
      expect(connection.listenerCount('connected')).toBe(0);
    });
  });
});
