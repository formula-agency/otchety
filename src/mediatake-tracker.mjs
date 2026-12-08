export function buildTracker(account, leads, eligible, generatedAt = new Date()) {
  const start = Date.parse(account.startedAt);
  if (!Number.isFinite(start) || !Number.isSafeInteger(account.capacity) || account.capacity <= 0
      || !Number.isSafeInteger(account.openingBalance) || account.openingBalance < 0
      || account.openingBalance > account.capacity) {
    throw new Error('Invalid Media Take account configuration');
  }
  const daily = new Map();
  const dateFormatter = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Yekaterinburg' });
  for (const lead of leads) {
    const time = Date.parse(lead.date_create || lead.DATE_CREATE || '');
    if (!Number.isFinite(time) || time < start || time > generatedAt.getTime() || !eligible(lead)) continue;
    const day = dateFormatter.format(new Date(time));
    daily.set(day, (daily.get(day) || 0) + 1);
  }
  const days = [...daily].sort(([a], [b]) => b.localeCompare(a)).map(([date, count]) => ({ date, count }));
  const used = days.reduce((sum, item) => sum + item.count, 0);
  return { ...account, generatedAt: generatedAt.toISOString(), used, balance: account.openingBalance - used, days };
}
