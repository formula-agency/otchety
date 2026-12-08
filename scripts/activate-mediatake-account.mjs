import { writeFile } from 'node:fs/promises';

const raw = process.env.ACCOUNT_CONTACTS || '';
if (!/^[1-9]\d*$/.test(raw) || !Number.isSafeInteger(Number(raw))) {
  throw new Error('Enter a positive whole number of contacts');
}
const capacity = Number(raw);
const account = { capacity, openingBalance: capacity, startedAt: new Date().toISOString() };
await writeFile('tracker/account.json', `${JSON.stringify(account, null, 2)}\n`);
