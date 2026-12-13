# SPDX-License-Identifier: Apache-2.0
"""SDK observer: only proved native receipts authorize stream acknowledgement."""

from __future__ import annotations

import asyncio
from typing import Any

from egregore.nexus import Client, ProtocolError, StreamGap

from .evidence import batch_for_record, gap_record, occurrence_record, source_identity
from .protocol import RecorderError, require, validate_receipt


def commit_record(recorder: Any, record: dict, checkpoint: str | None, state: dict) -> None:
    batch = batch_for_record(recorder, record, checkpoint)
    result = recorder.append(batch)
    receipt = result['receipt']
    validate_receipt(receipt)
    require(receipt['source'] == recorder.source and receipt['batch_id'] == batch['batch_id']
            and receipt['checkpoint'] == checkpoint and receipt['row_ids'] == [record['record_id']]
            and receipt['version']['revision'] == record['payload']['ordinal'], 'receipt_mismatch')
    # Recorder.append independently verified lookup, exact request digest, and
    # committed predecessor. No delivered frame or optimistic row is authority.
    state['receipt'] = receipt


async def consume(client: Client, binding: dict, recorder: Any, state: dict) -> None:
    try:
        require(recorder.source == source_identity(binding), 'binding_mismatch')
        durable = recorder.status()
        state.update(state='starting', error=None, receipt=durable['latest_receipt'])
        checkpoint = None if durable['latest_receipt'] is None else durable['latest_receipt']['checkpoint']
        async with client.sessions.bind(binding['agentId'], binding['sessionId']).events.open(after=checkpoint) as stream:
            async for delivery in stream:
                ordinal = recorder.status()['version']['revision'] + 1
                record = occurrence_record(binding, delivery.source.descriptor, delivery.envelope, ordinal)
                commit_record(recorder, record, delivery.cursor, state)
                delivery.ack()
                state.update(state='recording', error=None)
    except StreamGap as error:
        try:
            durable = recorder.status()
            previous = durable['latest_receipt']
            record = gap_record(binding, error.envelope, previous, durable['version']['revision'] + 1)
            checkpoint = None if previous is None else previous['checkpoint']
            commit_record(recorder, record, checkpoint, state)
            state.update(state='gap', error='source_gap')
        except Exception as failure:
            state.update(state='error', error=failure.code if isinstance(failure, RecorderError) else 'gap_commit_failed')
    except asyncio.CancelledError:
        # Append/journal reconciliation is synchronous in this dedicated process;
        # cancellation can stop source intake, never split an admitted native call.
        state.update(state='stopped')
    except Exception as error:
        # Never expose event payloads, authentication or arbitrary native text.
        code = error.code if isinstance(error, RecorderError) else (
            'source_protocol' if isinstance(error, ProtocolError) else 'source_unavailable')
        state.update(state='error', error=code)
