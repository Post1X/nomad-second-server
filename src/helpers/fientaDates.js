import moment from 'moment';

/**
 * Разбор дат со страниц Fienta.
 *
 * Fienta пишет дату на языке страницы (en / ru / et) и указывает год, только если он не текущий:
 *   "Wednesday 28. January at 10:30 - 17:00"
 *   "Friday 8. January 2027 at 20:00 - 22:00"
 *   "Tuesday 23. February at 09:00 - Thursday 25. March 2027 at 15:00"  (год — только у конца диапазона)
 *   "Пятница 27. марта, 20:30 - 23:00"
 *   "Reede, 1. august 2025 - Kolmapäev, 9. detsember 2037 EEST"
 *   "Wed, 28 Jan" + "19:00"  (серии, старая вёрстка)
 *   "2026-12-11" + "7:00 PM"  (серии, series-picker)
 *   "Fr. 11. Dez 20:00"  (немецкая версия сайта)
 * У диапазона берётся первая дата. Если года нет, он берётся из конца диапазона, иначе — по дню недели.
 */

const MONTHS = {
  january: 0, jan: 0, february: 1, feb: 1, march: 2, mar: 2, april: 3, apr: 3, may: 4, june: 5, jun: 5,
  july: 6, jul: 6, august: 7, aug: 7, september: 8, sep: 8, sept: 8, october: 9, oct: 9,
  november: 10, nov: 10, december: 11, dec: 11,
  января: 0, январь: 0, февраля: 1, февраль: 1, марта: 2, март: 2, апреля: 3, апрель: 3, мая: 4, май: 4,
  июня: 5, июнь: 5, июля: 6, июль: 6, августа: 7, август: 7, сентября: 8, сентябрь: 8,
  октября: 9, октябрь: 9, ноября: 10, ноябрь: 10, декабря: 11, декабрь: 11,
  jaanuar: 0, veebruar: 1, märts: 2, aprill: 3, mai: 4, juuni: 5, juuli: 6, oktoober: 9, detsember: 11,
  // de (Fienta иногда отдаёт немецкую версию по стране сервера)
  januar: 0, jän: 0, februar: 1, märz: 2, mär: 2, juni: 5, juli: 6, oktober: 9, okt: 9,
  dezember: 11, dez: 11,
};

const WEEKDAYS = {
  sunday: 0, sun: 0, monday: 1, mon: 1, tuesday: 2, tue: 2, wednesday: 3, wed: 3, thursday: 4, thu: 4,
  friday: 5, fri: 5, saturday: 6, sat: 6,
  воскресенье: 0, понедельник: 1, вторник: 2, среда: 3, четверг: 4, пятница: 5, суббота: 6,
  pühapäev: 0, esmaspäev: 1, teisipäev: 2, kolmapäev: 3, neljapäev: 4, reede: 5, laupäev: 6,
  sonntag: 0, montag: 1, dienstag: 2, mittwoch: 3, donnerstag: 4, freitag: 5, samstag: 6, sonnabend: 6,
};

const has = (obj, key) => Object.prototype.hasOwnProperty.call(obj, key);

/** День и месяц: "8. January", "27. марта", "28 Jan" или "January 28". */
const findDayMonth = (text) => {
  for (const m of text.matchAll(/(?<![\d:])(\d{1,2})\.?\s+(\p{L}+)/gu)) {
    if (has(MONTHS, m[2])) return { day: Number(m[1]), month: MONTHS[m[2]] };
  }
  for (const m of text.matchAll(/(\p{L}+)\.?\s+(\d{1,2})(?![\d:])/gu)) {
    if (has(MONTHS, m[1])) return { day: Number(m[2]), month: MONTHS[m[1]] };
  }
  return null;
};

/** Одна дата (без диапазона) → { day, month, year, weekday, hour, minute } или null. */
const parseDatePart = (str) => {
  const text = String(str || '').normalize('NFC').toLowerCase();
  // "2026-12-11" — так даты серии отдаёт series-picker
  const iso = text.match(/(?<!\d)(20\d{2})-(\d{2})-(\d{2})(?!\d)/);
  const dayMonth = iso ? { day: Number(iso[3]), month: Number(iso[2]) - 1 } : findDayMonth(text);
  if (!dayMonth || dayMonth.day < 1 || dayMonth.day > 31 || dayMonth.month > 11) return null;

  const weekdayWord = (text.match(/\p{L}+/gu) || []).find((w) => has(WEEKDAYS, w));
  const yearMatch = text.match(/(?<!\d)(20\d{2})(?![\d:])/);
  // "20:00", "7:00 PM"
  const timeMatch = text.match(/(?<!\d)(\d{1,2}):(\d{2})(?!\d)(?:\s*([ap])\.?m\b)?/);
  let hour = timeMatch ? Number(timeMatch[1]) : null;
  const minute = timeMatch ? Number(timeMatch[2]) : null;
  if (timeMatch?.[3] === 'p' && hour < 12) hour += 12;
  if (timeMatch?.[3] === 'a' && hour === 12) hour = 0;
  const timeOk = hour != null && hour < 24 && minute < 60;

  return {
    ...dayMonth,
    year: yearMatch ? Number(yearMatch[1]) : null,
    weekday: weekdayWord ? WEEKDAYS[weekdayWord] : null,
    hour: timeOk ? hour : null,
    minute: timeOk ? minute : null,
  };
};

const buildDate = (part, year) => {
  const m = moment({
    year, month: part.month, date: part.day, hour: part.hour || 0, minute: part.minute || 0,
  });
  return m.isValid() ? m : null;
};

/** Год начала: свой → из конца диапазона → по дню недели → текущий. */
const resolveStart = (start, end, now) => {
  if (start.year) return buildDate(start, start.year);

  let years;
  if (end?.year) {
    const startsLater = start.month > end.month || (start.month === end.month && start.day > end.day);
    years = startsLater ? [end.year - 1, end.year] : [end.year, end.year - 1];
  } else {
    const y = now.getFullYear();
    years = [y, y + 1, y - 1, y + 2];
  }

  const dates = years.map((y) => buildDate(start, y)).filter(Boolean);
  if (start.weekday != null) {
    const sameWeekday = dates.find((d) => d.day() === start.weekday);
    if (sameWeekday) return sameWeekday;
  }
  return dates[0] || null;
};

/** Дата начала мероприятия (Date) или null. timeStr — отдельная строка времени (серии). */
export const parseDateTime = (dateTimeStr, timeStr = null, now = new Date()) => {
  if (!dateTimeStr || typeof dateTimeStr !== 'string') return null;

  try {
    let text = dateTimeStr.replace(/\s+/g, ' ').trim();
    if (typeof timeStr === 'string' && timeStr.trim()) text = `${text} ${timeStr.trim()}`;

    const range = text.match(/^(.+?)\s+[-–—]\s+(.+)$/);
    const end = range ? parseDatePart(range[2]) : null;
    let start = parseDatePart(range ? range[1] : text);

    // "28 - 30 January": у начала только число — месяц и год берём у конца
    if (!start && range && end) {
      const dayOnly = range[1].match(/^\D*?(\d{1,2})\.?$/);
      if (dayOnly) {
        start = { ...end, day: Number(dayOnly[1]), weekday: null, hour: null, minute: null };
      }
    }
    if (!start) return null;

    const date = resolveStart(start, end, now);
    return date ? date.toDate() : null;
  } catch (e) {
    return null;
  }
};

export default parseDateTime;
