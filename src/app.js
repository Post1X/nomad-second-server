import createError from 'http-errors';
import express from 'express';
import path from 'path';
import cookieParser from 'cookie-parser';
import cors from 'cors';
import indexRouter from './routes';
import mongooseConnect from './helpers/mongooseConnect';
import { MAX_FIELDS_SIZE_MB } from './helpers/constants';
import { createLoggerWithSource } from './helpers/logger';
import setupCron from './helpers/cron';
import { closeInterruptedRuns } from './helpers/startParseRun';

const logger = createLoggerWithSource('APP');

// Puppeteer иногда отклоняет промис в своём фоновом обработчике — например, когда к странице подключается
// iframe или воркер и Chrome не отвечает ("Network.enable timed out"). try/catch в парсере его не ловит, и Node
// из-за такой ошибки завершает весь процесс. Ошибки протокола браузера только логируем: парсер сам перезапустит
// браузер, если тот завис. Любая другая необработанная ошибка по-прежнему роняет процесс (pm2 его поднимет).
const BROWSER_ERROR_NAMES = new Set(['ProtocolError', 'TargetCloseError']);
process.on('unhandledRejection', (reason) => {
  if (BROWSER_ERROR_NAMES.has(reason?.name)) {
    logger.warn(`Ignored background browser error: ${reason.message}`);
    return;
  }
  throw reason;
});

const app = express();

app.use(cors({
  origin: '*',
}));

// view engine setup
app.set('views', path.join(__dirname, 'views'));
app.set('view engine', 'jade');

app.use((req, res, next) => {
  logger.info(`${req.method} ${req.path} - ${req.ip}`);
  next();
});

app.use(express.json({ limit: `${MAX_FIELDS_SIZE_MB}mb` }));
app.use(express.urlencoded({ extended: true, limit: `${MAX_FIELDS_SIZE_MB}mb` }));
app.use(cookieParser());

mongooseConnect(async () => {
  logger.info('Server initialized');
  try {
    await closeInterruptedRuns();
  } catch (e) {
    logger.error(`closeInterruptedRuns failed: ${e.message}`);
  }
  setupCron();
});

app.use('/', indexRouter);

// catch 404 and forward to error handler
app.use((req, res, next) => {
  next(createError(404));
});

// error handler
app.use((err, req, res, next) => {
  res.locals.message = err.message;
  res.locals.error = req.app.get('env') === 'development' ? err : {};

  res.status(err.status || 500).send({
    status: 'error',
    message: err.message,
    errors: err.errors,
  });
});

module.exports = app;

