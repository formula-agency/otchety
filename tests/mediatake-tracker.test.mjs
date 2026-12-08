import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildTracker } from '../src/mediatake-tracker.mjs';

const account = { capacity: 3000, openingBalance: 314, startedAt: '2026-12-08T16:28:47+05:00' };
const now = new Date('2026-12-10T12:00:00+05:00');

test('subtracts matching new leads once and groups by Yekaterinburg date', () => {
  const leads = [
    { date_create: '2026-12-08T16:28:46+05:00', eligible: true },
    { date_create: '2026-12-08T16:28:47+05:00', eligible: true },
    { date_create: '2026-12-08T20:00:00Z', eligible: true },
    { date_create: '2026-12-09T12:00:00+05:00', eligible: false },
    { date_create: '2026-12-11T12:00:00+05:00', eligible: true },
  ];
  const result = buildTracker(account, leads, (lead) => lead.eligible, now);
  assert.equal(result.balance, 312);
  assert.equal(result.used, 2);
  assert.deepEqual(result.days, [{ date: '2026-12-09', count: 1 }, { date: '2026-12-08', count: 1 }]);
});

test('exposes an overrun rather than hiding it', () => {
  const result = buildTracker({ ...account, openingBalance: 0 }, [{ date_create: '2026-12-09T00:00:00+05:00' }], () => true, now);
  assert.equal(result.balance, -1);
});

test('rejects invalid account configuration', () => {
  assert.throws(() => buildTracker({ ...account, openingBalance: 3001 }, [], () => true, now));
});
