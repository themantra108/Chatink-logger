/**
 * NSE Swing Tracker v3.8.0 — Apps Script glue.
 * GitHub Actions owns Yahoo fetch, Nifty 500 math, live scanner metrics and EOD cache.
 * This file installs IST triggers that dispatch those jobs, keeps calendar helpers,
 * and leaves sheet writes to Bridge.gs doPost.
 */

var EV = {
  VERSION: 'v3.8.0',
  TZ: 'Asia/Kolkata',
  HANDLER: 'dispatchEvening',
  CACHE_TAB: 'EOD_Cache',
  WORK_TAB: '_Evening_Work'
};

/**
 * Idempotent installer for v3.8.0.
 * Triggers (Asia/Kolkata):
 *   live morning dispatches 09:32, 09:46, 09:55, 10:10
 *   alertM30ORH_0947 ~09:50
 *   live close dispatches 15:02, 15:12, 15:22
 *   alertCloseCheck_1510 ~15:10
 *   evening dispatch 16:45
 *   watchdog 10:20, 15:30, 17:15
 *   weeklyReviewJob Sunday ~19:00
 */
function setup() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  ensureHiddenTab_(ss, EV.CACHE_TAB);
  ensureHiddenTab_(ss, EV.WORK_TAB);
  ensureBridgeTabs_(ss);

  var managedHandlers = [
    'dispatchLiveMorning', 'dispatchLiveClose', 'dispatchEvening', 'watchdogMissedRuns',
    'scheduleExactSessionTriggers',
    'alertM30ORH_0947', 'retryM30ORH_0947', 'alertCloseCheck_1510', 'retryCloseCheck_1510',
    'weeklyReviewJob', 'eveningJob', 'eveningContinue', 'runEveningNow',
    'checkOpenTrades_1510', 'syncM30ORH_0946'
  ];
  ScriptApp.getProjectTriggers().forEach(function (t) {
    if (managedHandlers.indexOf(t.getHandlerFunction()) !== -1) ScriptApp.deleteTrigger(t);
  });

  // Daily planner installs exact one-shot IST triggers. GitHub cron is not used.
  ScriptApp.newTrigger('scheduleExactSessionTriggers').timeBased().everyDays(1).atHour(8).nearMinute(50).inTimezone(EV.TZ).create();
  ScriptApp.newTrigger('weeklyReviewJob').timeBased().onWeekDay(ScriptApp.WeekDay.SUNDAY).atHour(19).nearMinute(0).inTimezone(EV.TZ).create();
  scheduleExactSessionTriggers();

  var msg = 'Setup v3.8.0 done: exact IST session triggers planned. Deploy the web app and set Script Properties before the first live window.';
  Logger.log(msg);
  return msg;
}

/** Install one-shot triggers at exact IST clock times for today. */
function scheduleExactSessionTriggers() {
  var handlers = ['dispatchLiveMorning', 'dispatchLiveClose', 'dispatchEvening', 'watchdogMissedRuns', 'alertM30ORH_0947', 'alertCloseCheck_1510'];
  ScriptApp.getProjectTriggers().forEach(function (t) {
    if (handlers.indexOf(t.getHandlerFunction()) !== -1 && t.getEventType() === ScriptApp.EventType.CLOCK) {
      // Keep the daily planner and Sunday weekly trigger; drop prior one-shot session clocks.
      var src = String(t.getTriggerSource());
      if (t.getHandlerFunction() !== 'weeklyReviewJob') ScriptApp.deleteTrigger(t);
    }
  });
  var today = todayIst_();
  var stamps = [
    ['dispatchLiveMorning', '09:32:00'],
    ['dispatchLiveMorning', '09:46:00'],
    ['alertM30ORH_0947', '09:50:00'],
    ['dispatchLiveMorning', '09:55:00'],
    ['dispatchLiveMorning', '10:10:00'],
    ['watchdogMissedRuns', '10:20:00'],
    ['dispatchLiveClose', '15:02:00'],
    ['alertCloseCheck_1510', '15:10:00'],
    ['dispatchLiveClose', '15:12:00'],
    ['dispatchLiveClose', '15:22:00'],
    ['watchdogMissedRuns', '15:30:00'],
    ['dispatchEvening', '16:45:00'],
    ['watchdogMissedRuns', '17:15:00']
  ];
  stamps.forEach(function (pair) {
    var when = new Date(today + 'T' + pair[1] + '+05:30');
    if (when.getTime() > Date.now() + 15000) {
      ScriptApp.newTrigger(pair[0]).timeBased().at(when).create();
    }
  });
}

function eveningJob() { dispatchEvening(); }
function runEveningNow() { dispatchEvening(); }
function runEveningForce() { dispatchGithub_('nse_evening', { force: true, requested_ist: brNowIst_() }); }

function todayIst_() {
  return Utilities.formatDate(new Date(), EV.TZ, 'yyyy-MM-dd');
}

function checkTradingDay_(ss) {
  var nr = ss.getRangeByName('HOLIDAYS');
  if (!nr) return { ok: false, holidaysLoaded: false, reason: 'HOLIDAYS named range is missing (fail closed).' };
  var hol = {};
  var n = 0;
  nr.getValues().forEach(function (r) {
    var d = dateKey_(r[0]);
    if (d) { hol[d] = true; n++; }
  });
  if (n === 0) return { ok: false, holidaysLoaded: false, reason: 'HOLIDAYS named range is empty (fail closed).' };
  var now = new Date();
  var dow = Number(Utilities.formatDate(now, EV.TZ, 'u'));
  var today = todayIst_();
  if (dow >= 6) return { ok: false, holidaysLoaded: true, reason: 'weekend ' + today };
  if (hol[today]) return { ok: false, holidaysLoaded: true, reason: 'NSE holiday ' + today };
  return { ok: true, holidaysLoaded: true, reason: '' };
}

function dateKey_(v) {
  if (v === null || v === undefined || v === '') return '';
  if (Object.prototype.toString.call(v) === '[object Date]') {
    return isNaN(v.getTime()) ? '' : Utilities.formatDate(v, EV.TZ, 'yyyy-MM-dd');
  }
  if (typeof v === 'number') {
    if (!isFinite(v) || v < 1) return '';
    var ms = Math.round((v - 25569) * 86400 * 1000);
    return Utilities.formatDate(new Date(ms), 'UTC', 'yyyy-MM-dd');
  }
  var s = String(v).trim();
  var m = s.match(/^(\d{4})-(\d{2})-(\d{2})/);
  if (m) return m[1] + '-' + m[2] + '-' + m[3];
  m = s.match(/^(\d{1,2})[\/-](\d{1,2})[\/-](\d{4})$/);
  if (m) return m[3] + '-' + ('0' + m[2]).slice(-2) + '-' + ('0' + m[1]).slice(-2);
  return '';
}

function ensureHiddenTab_(ss, name) {
  var sh = ss.getSheetByName(name);
  if (!sh) sh = ss.insertSheet(name);
  if (!sh.isSheetHidden()) sh.hideSheet();
  return sh;
}

function getOwnerAlertEmail_() {
  var prop = PropertiesService.getScriptProperties().getProperty('ALERT_EMAIL');
  if (prop && String(prop).trim()) return String(prop).trim();
  return Session.getEffectiveUser().getEmail();
}

function sendAlert_(status, body) {
  try {
    var to = getOwnerAlertEmail_();
    if (!to) { Logger.log('No owner email available; alert not sent.'); return; }
    MailApp.sendEmail(to, '[NSE tracker] ' + status + ' — ' + todayIst_(), body + '\n\nSheet: ' + SpreadsheetApp.getActiveSpreadsheet().getUrl());
  } catch (e) {
    Logger.log('Alert email failed: ' + e);
  }
}
