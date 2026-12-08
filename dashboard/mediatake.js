const number = new Intl.NumberFormat('ru-RU');
const date = new Intl.DateTimeFormat('ru-RU', { timeZone: 'Asia/Yekaterinburg', dateStyle: 'short' });
const dateTime = new Intl.DateTimeFormat('ru-RU', { timeZone: 'Asia/Yekaterinburg', dateStyle: 'short', timeStyle: 'short' });
const set = (id, value) => { document.getElementById(id).textContent = value; };

async function load() {
  const response = await fetch(`./data/mediatake-balance.json?t=${Date.now()}`, { cache: 'no-store' });
  if (!response.ok) throw new Error('Данные остатка пока недоступны.');
  const data = await response.json();
  set('updated', `Обновлено: ${dateTime.format(new Date(data.generatedAt))} по Екатеринбургу`);
  set('balance', number.format(data.balance));
  set('capacity', number.format(data.capacity));
  set('used', number.format(data.used));
  set('opening', number.format(data.openingBalance));
  set('since', `на ${dateTime.format(new Date(data.startedAt))}`);
  const body = document.getElementById('days');
  for (const item of data.days) {
    const row = body.insertRow();
    row.insertCell().textContent = date.format(new Date(`${item.date}T12:00:00+05:00`));
    row.insertCell().textContent = number.format(item.count);
  }
  document.getElementById('empty').hidden = data.days.length > 0;
  if (data.balance < 0) {
    const error = document.getElementById('error');
    error.textContent = 'Контактов поступило больше, чем было в остатке. Проверьте счет.';
    error.hidden = false;
  }
}
load().catch((error) => {
  document.getElementById('updated').textContent = 'Не удалось загрузить данные.';
  const notice = document.getElementById('error');
  notice.textContent = error.message;
  notice.hidden = false;
});
