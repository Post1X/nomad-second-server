/**
 * Даты серии со страницы Fienta (/s/<slug>): ссылка на каждое мероприятие серии, его дата и время.
 *
 * С осени 2026 список дат рисует Vue-компонент series-picker, а данные лежат JSON-ом в его
 * data-vue-props: { initialEvents: [{ url, starts_at_date: "2026-12-11", starts_at_time_str: "20:00" |
 * "7:00 PM", location_str, is_public, published }], totalCount }. Раньше были ссылки a.series-item в
 * #event-header — их тоже понимаем, на случай старых страниц.
 */

/**
 * Ссылка на мероприятие без якоря и языкового префикса (/de/, /et/ ...): Fienta иногда отдаёт ссылки
 * на версию сайта на языке страны сервера, а парсер разбирает английскую.
 */
export const normalizeFientaUrl = (href) => String(href || '')
  .split('#')[0]
  .trim()
  .replace(/^(https?:\/\/(?:www\.)?fienta\.com)\/[a-z]{2}(?=\/)/i, '$1');

/**
 * @returns {Promise<{ items: { href: string, date: string, time: string, location: string }[],
 *   total: number, source: 'series-picker' | 'series-item' | 'none' }>}
 *   total — сколько дат у серии по данным сайта (может быть больше items, если сайт отдал не все).
 */
export const extractSeriesItems = async (page) => {
  // Функция выполняется в браузере: только простой синтаксис (без [...spread], for...of, {...obj}) —
  // иначе Babel подставит свои вспомогательные функции, которых в браузере нет.
  const raw = await page.evaluate(() => {
    const text = (el) => (el ? el.textContent.replace(/\s+/g, ' ').trim() : '');
    const picker = document.querySelector('[data-vue-component="series-picker"]');
    if (picker) {
      try {
        const props = JSON.parse(picker.getAttribute('data-vue-props') || '{}');
        const items = (props.initialEvents || [])
          .filter((ev) => ev && ev.url && ev.is_public !== false && ev.published !== false)
          .map((ev) => ({
            href: ev.url,
            date: ev.starts_at_date || '',
            time: ev.starts_at_time_str || '',
            location: ev.location_str || '',
          }));
        return { items, total: Number(props.totalCount) || items.length, source: 'series-picker' };
      } catch (e) {
        // битый JSON — пробуем старую вёрстку
      }
    }

    const items = [];
    const header = document.querySelector('#event-header');
    const links = header ? header.querySelectorAll('a.series-item') : [];
    for (let i = 0; i < links.length; i += 1) {
      const href = links[i].getAttribute('href');
      if (href && href.indexOf('fienta.com') !== -1) {
        const texts = links[i].querySelectorAll('p.text-body');
        items.push({
          href, date: text(texts[0]), time: text(texts[1]), location: '',
        });
      }
    }
    if (items.length) return { items, total: items.length, source: 'series-item' };

    // У серии осталась одна дата — Fienta сразу открывает страницу этого мероприятия
    const isEventPage = header && header.querySelector('h1') && location.pathname.indexOf('/s/') === -1;
    if (isEventPage) {
      items.push({
        href: location.href,
        date: text(header.querySelector('p.time')),
        time: '',
        location: text(header.querySelector('p.location')),
      });
      return { items, total: 1, source: 'single' };
    }
    return { items, total: 0, source: 'none' };
  });

  return { ...raw, items: raw.items.map((item) => ({ ...item, href: normalizeFientaUrl(item.href) })) };
};

export default extractSeriesItems;
