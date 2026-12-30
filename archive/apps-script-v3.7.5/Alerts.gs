/**
 * Alerts.gs — Market-Hours Gmail-Only Alerts (v3.7.1)
 * Project: NSE Swing Trading Tracker — Jeff Sun Workflow
 *
 * Based on Gemini's MarketHours_GmailAlerts_v2_3.gs, audited & hardened with 6 fixes:
 *   1) Finite-number OHLCV validation (fixes NaN bypass in high < low check).
 *   2) v3.6.1 verdict classification: GO = starts with "GO — KITE CNC"; explicitly tags
 *      "(DAY-HIGH PROXY)", "WAIT — BEFORE 09:45", "3/3 — NO NEW ENTRIES", "NO GO — GAP RESISTANCE".
 *   3) Uses freshRows count (not stale initialTickers.length) in subject and skips empty fresh reads.
 *   4) Rejects formula errors (#REF!/#N/A/etc.) in 9:45 AM Execution ticker cells.
 *   5) Afternoon 15:10 Close-Check reads Trade Journal A3:Z32 (after verifying JOURNAL_LOG exists)
 *      to show v3.6.1 Current Stop (Col Z) and Trimmed? (Col Y) alongside initial Stop (Col F).
 *   6) O(1) ScriptProperties daily sent keys (AL_SENT_MORNING_DATE / AL_SENT_CLOSE_DATE).
 *
 * v3.8.0 reads Live_Feed written by GitHub Actions. Gmail only. Triggers installed by setup() in Code.gs.
 */

var AL_TZ_IST = 'Asia/Kolkata';
var AL_LTP_STALE_LIMIT_SEC = 120;   // 2-minute LTP freshness threshold
var AL_STABILITY_WAIT_MS = 15000;   // 15-second pause between Pass 1 and Pass 2
var AL_FORMULA_ERR_RE = /^#(REF!|N\/A|VALUE!|ERROR!|NAME\?|DIV\/0!|NUM!)$/i;

function alTodayIST_() {
  return Utilities.formatDate(new Date(), AL_TZ_IST, 'yyyy-MM-dd');
}

function alNowHHMM_() {
  return Number(Utilities.formatDate(new Date(), AL_TZ_IST, 'HHmm'));
}

function alFmtPrice_(val) {
  if (val === null || val === undefined || val === '' || !isFinite(Number(val))) return 'NA';
  return '\u20b9' + Number(val).toFixed(2);
}

function alFmtMoneyText_(val) {
  var s = String(val === null || val === undefined ? '' : val).trim();
  if (!s || s === '\u2014' || s === '-') return 'NA';
  var cleaned = s.replace(/^\u20b9+\s*/, '');
  return cleaned ? ('\u20b9' + cleaned) : 'NA';
}

function alIsFormulaError_(val) {
  return AL_FORMULA_ERR_RE.test(String(val === null || val === undefined ? '' : val).trim());
}

/**
 * Classifies v3.6.1+ 9:45 AM Execution Col B verdict strings.
 * GO = starts with "GO — KITE CNC" (case-insensitive).
 */
function alClassifyVerdict_(verdict) {
  var v = String(verdict === null || verdict === undefined ? '' : verdict).trim();
  var u = v.toUpperCase();
  var isProxy = /\(DAY-HIGH PROXY\)/i.test(v);
  if (!v || alIsFormulaError_(v)) {
    return { kind: 'ERROR', isGo: false, isProxy: isProxy, tag: '[ERR]', text: v || 'Missing verdict' };
  }
  if (u.indexOf('GO \u2014 KITE CNC') === 0 || u.indexOf('GO - KITE CNC') === 0) {
    return { kind: 'GO', isGo: true, isProxy: isProxy, tag: isProxy ? '[GO*PROXY]' : '[GO]', text: v };
  }
  if (u.indexOf('WAIT') === 0) {
    return { kind: 'WAIT', isGo: false, isProxy: isProxy, tag: '[WAIT]', text: v };
  }
  if (u.indexOf('3/3') === 0 || u.indexOf('NO NEW ENTRIES') !== -1) {
    return { kind: 'LIMIT', isGo: false, isProxy: isProxy, tag: '[LIMIT]', text: v };
  }
  if (u.indexOf('NO GO') === 0 || u.indexOf('PAUSE') === 0 || u.indexOf('ABORT') === 0 || u.indexOf('SCANNER:') === 0) {
    return { kind: 'BLOCKED', isGo: false, isProxy: isProxy, tag: '[BLOCKED]', text: v };
  }
  return { kind: 'OTHER', isGo: false, isProxy: isProxy, tag: '[INFO]', text: v };
}

/**
 * Fail-closed config loader: rejects missing keys AND spreadsheet formula errors (#REF!, #N/A, etc.).
 */
function alLoadRequiredConfig_(ss) {
  var rng = ss.getRangeByName('CONFIG_EXPORT');
  if (!rng) return { ok: false, error: 'Named Range CONFIG_EXPORT is missing.' };
  var cfg = {};
  rng.getValues().forEach(function (r) {
    if (r[0] !== null && r[0] !== undefined && String(r[0]).trim() !== '') {
      cfg[String(r[0]).trim()] = r[1];
    }
  });
  var required = ['market_regime', 'lod_cap_atr_active', 'nifty_death_cross_gate'];
  var bad = [];
  required.forEach(function (k) {
    var v = cfg[k];
    if (v === null || v === undefined || String(v).trim() === '' || alIsFormulaError_(v)) {
      bad.push(k + '=' + v);
    }
  });
  if (bad.length) {
    return { ok: false, error: 'CONFIG_EXPORT invalid/missing keys: ' + bad.join(', ') };
  }
  return { ok: true, cfg: cfg };
}

/**
 * Fail-closed trading-day check: skips weekends + HOLIDAYS Named Range.
 * Also warns if HOLIDAYS contains zero dates for the current calendar year.
 */
function alCheckTradingDayIST_(ss) {
  var now = new Date();
  var day = Number(Utilities.formatDate(now, AL_TZ_IST, 'u')); // 1=Mon..7=Sun
  if (day < 1 || day > 5) {
    return { ok: true, isTradingDay: false, reason: 'Weekend', yearWarning: '' };
  }

  var holRng = ss.getRangeByName('HOLIDAYS');
  if (!holRng) {
    return { ok: false, isTradingDay: false, reason: 'Named Range HOLIDAYS is missing (fail-closed).', yearWarning: '' };
  }

  var todayStr = alTodayIST_();
  var currentYear = todayStr.slice(0, 4);
  var vals = holRng.getValues();
  var validHolidayCount = 0;
  var currentYearHolidayCount = 0;

  for (var i = 0; i < vals.length; i++) {
    for (var j = 0; j < vals[i].length; j++) {
      var v = vals[i][j];
      if (!v) continue;
      var dStr = '';
      if (v instanceof Date && !isNaN(v.getTime())) {
        dStr = Utilities.formatDate(v, AL_TZ_IST, 'yyyy-MM-dd');
      } else {
        var s = String(v).trim();
        if (/^\d{4}-\d{2}-\d{2}/.test(s)) dStr = s.slice(0, 10);
      }
      if (dStr) {
        validHolidayCount++;
        if (dStr.slice(0, 4) === currentYear) currentYearHolidayCount++;
        if (dStr === todayStr) {
          return { ok: true, isTradingDay: false, reason: 'NSE Holiday (' + todayStr + ')', yearWarning: '' };
        }
      }
    }
  }

  if (validHolidayCount === 0) {
    return { ok: false, isTradingDay: false, reason: 'HOLIDAYS range contains no valid dates (fail-closed).', yearWarning: '' };
  }

  var yearWarning = currentYearHolidayCount === 0
    ? ('WARNING: HOLIDAYS range has 0 dates for ' + currentYear + ' — update holiday table.')
    : '';
  return { ok: true, isTradingDay: true, reason: 'Trading Day', yearWarning: yearWarning };
}

/** Read delayed M30 / LTP values written by the GitHub live job. */
function alReadLiveFeedM30_(ss, symbols) {
  var sh = ss.getSheetByName('Live_Feed');
  if (!sh) return { ok: false, fetchError: 'Live_Feed tab is missing. Run setup() and wait for the 09:46 IST live job.' };
  var values = sh.getDataRange().getValues();
  var bySym = {};
  for (var i = 1; i < values.length; i++) {
    var sym = String(values[i][0] || '').trim().toUpperCase();
    if (!sym) continue;
    var orh = values[i][14];
    var orl = values[i][15];
    var ltp = values[i][1];
    var ok = typeof orh === 'number' && isFinite(orh) && typeof ltp === 'number' && isFinite(ltp);
    bySym[sym] = {
      stableVerified: ok,
      m30Orh: orh,
      m30Orl: orl,
      ltp: ltp,
      ltpAgeSec: null,
      delayMeta: 'Yahoo delayed',
      error: ok ? '' : 'Live_Feed row incomplete or M30 ORH not confirmed'
    };
  }
  var out = {};
  symbols.forEach(function (sym) {
    out[sym] = bySym[sym] || { stableVerified: false, error: 'Symbol missing from Live_Feed', ltp: null, ltpAgeSec: null, delayMeta: 'Yahoo delayed' };
  });
  return { ok: true, data: out };
}

/**
 * Legacy Yahoo fetch kept unused. Live quotes now come from GitHub Actions.
 * Validates: >=09:45 IST dual timestamps, finite non-null OHLCV, high >= low > 0, and <=120s LTP freshness.
 */
function alFetchYahooM30SinglePass_(symbols, todayStr, today0945Epoch) {
  if (!symbols.length) return { ok: true, data: {} };
  var nowEpoch = Math.floor(Date.now() / 1000);
  var requests = symbols.map(function (sym) {
    return {
      url: 'https://query1.finance.yahoo.com/v8/finance/chart/' + encodeURIComponent(sym) + '.NS?interval=30m&range=1d',
      muteHttpExceptions: true,
      headers: { 'User-Agent': 'Mozilla/5.0' }
    };
  });

  var responses;
  try {
    responses = UrlFetchApp.fetchAll(requests);
  } catch (e) {
    return { ok: false, fetchError: 'UrlFetchApp.fetchAll failed: ' + e };
  }

  var out = {};
  responses.forEach(function (res, idx) {
    var sym = symbols[idx];
    var code = res.getResponseCode();
    if (code !== 200) {
      out[sym] = { barClosedStrict: false, error: 'HTTP ' + code };
      return;
    }
    try {
      var json = JSON.parse(res.getContentText());
      var result = json.chart && json.chart.result && json.chart.result[0];
      if (!result || !result.timestamp || !result.indicators || !result.indicators.quote) {
        out[sym] = { barClosedStrict: false, error: 'No bar data' };
        return;
      }

      var timestamps = result.timestamp;
      var q = result.indicators.quote[0];
      var meta = result.meta || {};
      var mktTime = (meta.regularMarketTime !== null && meta.regularMarketTime !== undefined && isFinite(Number(meta.regularMarketTime)))
        ? Number(meta.regularMarketTime) : null;
      var delayMeta = (meta.exchangeDataDelayedBy !== null && meta.exchangeDataDelayedBy !== undefined)
        ? String(meta.exchangeDataDelayedBy) : 'blank';
      var ltp = (meta.regularMarketPrice !== null && meta.regularMarketPrice !== undefined && isFinite(Number(meta.regularMarketPrice)))
        ? Number(meta.regularMarketPrice) : null;
      var ltpAgeSec = mktTime !== null ? (nowEpoch - mktTime) : null;
      var ltpFresh = ltpAgeSec !== null && ltpAgeSec >= -120 && ltpAgeSec <= AL_LTP_STALE_LIMIT_SEC;

      var matchIdx = -1;
      for (var i = 0; i < timestamps.length; i++) {
        var dt = new Date(timestamps[i] * 1000);
        var bDate = Utilities.formatDate(dt, AL_TZ_IST, 'yyyy-MM-dd');
        var bTime = Utilities.formatDate(dt, AL_TZ_IST, 'HH:mm');
        if (bDate === todayStr && bTime === '09:15') {
          matchIdx = i;
          break;
        }
      }

      if (matchIdx === -1) {
        var firstDt = timestamps.length ? new Date(timestamps[0] * 1000) : null;
        var firstLabel = firstDt ? Utilities.formatDate(firstDt, AL_TZ_IST, 'yyyy-MM-dd HH:mm') : 'none';
        out[sym] = {
          barClosedStrict: false,
          error: 'No ' + todayStr + ' 09:15 bar yet (first=' + firstLabel + ')',
          mktTime: mktTime, ltp: ltp, ltpFresh: ltpFresh, ltpAgeSec: ltpAgeSec, delayMeta: delayMeta
        };
        return;
      }

      var hasBarAtOrAfter0945 = false;
      for (var j = matchIdx + 1; j < timestamps.length; j++) {
        if (Number(timestamps[j]) >= today0945Epoch) {
          hasBarAtOrAfter0945 = true;
          break;
        }
      }
      var mktAtOrAfter0945 = mktTime !== null && mktTime >= today0945Epoch;

      var rawH = q.high ? q.high[matchIdx] : null;
      var rawL = q.low ? q.low[matchIdx] : null;
      var rawC = q.close ? q.close[matchIdx] : null;
      var rawV = q.volume ? q.volume[matchIdx] : null;
      var m30Orh = (rawH !== null && rawH !== undefined) ? Number(rawH) : null;
      var m30Orl = (rawL !== null && rawL !== undefined) ? Number(rawL) : null;
      var m30Close = (rawC !== null && rawC !== undefined) ? Number(rawC) : null;
      var m30Vol = (rawV !== null && rawV !== undefined) ? Number(rawV) : null;

      if (!mktAtOrAfter0945 || !hasBarAtOrAfter0945) {
        out[sym] = {
          barClosedStrict: false,
          error: '09:15 bar unconfirmed (mkt>=09:45:' + mktAtOrAfter0945 + ', nextBar>=09:45:' + hasBarAtOrAfter0945 + ')',
          mktTime: mktTime, m30Orh: m30Orh, m30Orl: m30Orl, m30Close: m30Close, m30Vol: m30Vol,
          ltp: ltp, ltpFresh: ltpFresh, ltpAgeSec: ltpAgeSec, delayMeta: delayMeta
        };
        return;
      }

      if (m30Orh === null || m30Orl === null || m30Close === null || m30Vol === null ||
          !isFinite(m30Orh) || !isFinite(m30Orl) || !isFinite(m30Close) || !isFinite(m30Vol)) {
        out[sym] = {
          barClosedStrict: false,
          error: '09:15 bar has null/non-finite OHLCV field',
          mktTime: mktTime, ltp: ltp, ltpFresh: ltpFresh, ltpAgeSec: ltpAgeSec, delayMeta: delayMeta
        };
        return;
      }

      if (m30Orh <= 0 || m30Orl <= 0 || m30Close <= 0 || m30Vol < 0 || m30Orh < m30Orl) {
        out[sym] = {
          barClosedStrict: false,
          error: 'Invalid candle (H:' + m30Orh + ', L:' + m30Orl + ', C:' + m30Close + ', V:' + m30Vol + ')',
          mktTime: mktTime, ltp: ltp, ltpFresh: ltpFresh, ltpAgeSec: ltpAgeSec, delayMeta: delayMeta
        };
        return;
      }

      out[sym] = {
        barClosedStrict: true,
        mktTime: mktTime, m30Orh: m30Orh, m30Orl: m30Orl, m30Close: m30Close, m30Vol: m30Vol,
        ltp: ltp, ltpFresh: ltpFresh, ltpAgeSec: ltpAgeSec, delayMeta: delayMeta
      };
    } catch (e) {
      out[sym] = { barClosedStrict: false, error: String(e) };
    }
  });
  return { ok: true, data: out };
}

/**
 * Two-pass anti-stale stability verification:
 * - Runs Pass 1 on ALL symbols -> sleeps 15s -> runs Pass 2 on ALL symbols (re-including Pass-1 unconfirmed).
 * - Requires BOTH passes strictly closed, OHLCV unchanged, p2.mktTime > p1.mktTime, AND p2.ltpFresh (<=120s).
 */
function alFetchStableYahooM30Batch_(symbols) {
  var todayStr = alTodayIST_();
  var today0945Epoch = Math.floor(new Date(todayStr + 'T09:45:00+05:30').getTime() / 1000);

  var r1 = alFetchYahooM30SinglePass_(symbols, todayStr, today0945Epoch);
  if (!r1.ok) return { ok: false, fetchError: r1.fetchError };

  Utilities.sleep(AL_STABILITY_WAIT_MS);

  var r2 = alFetchYahooM30SinglePass_(symbols, todayStr, today0945Epoch);
  if (!r2.ok) return { ok: false, fetchError: r2.fetchError };

  var verified = {};
  symbols.forEach(function (sym) {
    var p1 = r1.data[sym] || { barClosedStrict: false, error: 'Pass 1 missing' };
    var p2 = r2.data[sym] || { barClosedStrict: false, error: 'Pass 2 missing' };

    if (!p1.barClosedStrict || !p2.barClosedStrict) {
      var reason = !p2.barClosedStrict ? p2.error : ('Pass 1 unconfirmed (' + p1.error + '); only 1 confirmed pass');
      verified[sym] = Object.assign({}, p2, { stableVerified: false, error: reason });
      return;
    }

    var unchanged =
      p1.m30Orh === p2.m30Orh &&
      p1.m30Orl === p2.m30Orl &&
      p1.m30Close === p2.m30Close &&
      p1.m30Vol === p2.m30Vol;

    if (!unchanged) {
      verified[sym] = Object.assign({}, p2, {
        stableVerified: false,
        error: '09:15 bar still settling (H:' + p1.m30Orh + '->' + p2.m30Orh + ', C:' + p1.m30Close + '->' + p2.m30Close + ', V:' + p1.m30Vol + '->' + p2.m30Vol + ')'
      });
      return;
    }

    if (p1.mktTime === null || p2.mktTime === null || p2.mktTime <= p1.mktTime) {
      verified[sym] = Object.assign({}, p2, {
        stableVerified: false,
        error: 'Quote timestamp did not advance between passes (possible frozen feed)'
      });
      return;
    }

    if (!p2.ltpFresh) {
      var ageSec = p2.ltpAgeSec !== null ? (p2.ltpAgeSec + 's') : 'NA';
      verified[sym] = Object.assign({}, p2, {
        stableVerified: false,
        error: 'STALE LTP (' + ageSec + ' > ' + AL_LTP_STALE_LIMIT_SEC + 's)'
      });
      return;
    }

    verified[sym] = Object.assign({}, p2, { stableVerified: true });
  });

  return { ok: true, data: verified };
}

function alSendPrivateGmail_(subject, plainBody) {
  var props = PropertiesService.getScriptProperties();
  var recipient = props.getProperty('ALERT_EMAIL') || Session.getEffectiveUser().getEmail();
  if (!recipient) {
    Logger.log('Fail-closed: No ALERT_EMAIL or effective user Gmail available.');
    return false;
  }
  MailApp.sendEmail(recipient, subject, plainBody);
  return true;
}

function alHasSentToday_(key, todayStr) {
  return PropertiesService.getScriptProperties().getProperty(key) === todayStr;
}

function alMarkSentToday_(key, todayStr) {
  PropertiesService.getScriptProperties().setProperty(key, todayStr);
}

function alClearRetryHandler_(handlerName) {
  ScriptApp.getProjectTriggers().forEach(function (t) {
    if (t.getHandlerFunction() === handlerName) {
      ScriptApp.deleteTrigger(t);
    }
  });
}

function alScheduleSingleRetryAt_(handlerName, timeHHMMSS) {
  alClearRetryHandler_(handlerName);
  var todayStr = alTodayIST_();
  var retryTime = new Date(todayStr + 'T' + timeHHMMSS + '+05:30');
  if (retryTime.getTime() > Date.now() + 15000) {
    ScriptApp.newTrigger(handlerName)
      .timeBased()
      .at(retryTime)
      .create();
    Logger.log('Early fire detected; scheduled single one-off retry ' + handlerName + ' at ' + todayStr + ' ' + timeHHMMSS + ' IST.');
  }
}

function retryM30ORH_0947() {
  alClearRetryHandler_('retryM30ORH_0947');
  alertM30ORH_0947();
}

function retryCloseCheck_1510() {
  alClearRetryHandler_('retryCloseCheck_1510');
  alertCloseCheck_1510();
}

/**
 * ALERT 1 — ~09:48 AM IST M30 ORH & Sheet Verdict Brief (STRICTLY READ-ONLY, GMAIL-ONLY)
 */
function alertM30ORH_0947() {
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(10000)) return;
  try {
    var todayStr = alTodayIST_();
    if (alHasSentToday_('AL_SENT_MORNING_DATE', todayStr)) return;

    var ss = SpreadsheetApp.getActiveSpreadsheet();
    var dayCheck = alCheckTradingDayIST_(ss);
    if (!dayCheck.ok) {
      alSendPrivateGmail_('NSE Alert Aborted (Fail-Closed)', dayCheck.reason);
      return;
    }
    if (!dayCheck.isTradingDay) return;

    var hhmm = alNowHHMM_();
    if (hhmm < 947) {
      alScheduleSingleRetryAt_('retryM30ORH_0947', '09:48:00');
      return;
    }
    if (hhmm > 1015) return;

    var execSheet = ss.getSheetByName('9:45 AM Execution');
    if (!execSheet) {
      alSendPrivateGmail_('NSE Alert Aborted (Fail-Closed)', "Sheet '9:45 AM Execution' not found.");
      return;
    }

    var initialTickers = [];
    execSheet.getRange('A4:A18').getDisplayValues().forEach(function (r) {
      var sym = String(r[0] || '').trim().toUpperCase();
      if (sym && sym !== '\u2014' && sym.charAt(0) !== '=' && !alIsFormulaError_(sym)) {
        initialTickers.push(sym);
      }
    });
    if (!initialTickers.length) return;

    // v3.8.0: M30 ORH and LTP come from Live_Feed written by the GitHub live job.
    var batchRes = alReadLiveFeedM30_(ss, initialTickers);
    if (!batchRes.ok) {
      alSendPrivateGmail_('NSE 09:48 Live Feed Missing', batchRes.fetchError + '\nVerify M30 ORH directly on Zerodha Kite. Check Compute_Status for a missed GitHub run.');
      return;
    }

    // Re-check upper cutoff RIGHT BEFORE sending
    if (alNowHHMM_() > 1015) {
      Logger.log('Skipped send: crossed 10:15 IST cutoff during fetch.');
      return;
    }

    // Re-read fresh CONFIG_EXPORT and Col B verdicts RIGHT BEFORE sending
    var cfgRes = alLoadRequiredConfig_(ss);
    if (!cfgRes.ok) {
      alSendPrivateGmail_('NSE Alert Aborted (Fail-Closed)', cfgRes.error);
      return;
    }
    var cfg = cfgRes.cfg;
    var lodCapVal = Number(cfg.lod_cap_atr_active);
    var lodCapDisplay = isFinite(lodCapVal) && lodCapVal <= 1
      ? (Math.round(lodCapVal * 100) + '%')
      : String(cfg.lod_cap_atr_active);

    var freshRows = execSheet.getRange('A4:P18').getDisplayValues();
    var quotes = batchRes.data;
    var itemLines = [];
    var goCount = 0;
    var proxyCount = 0;

    freshRows.forEach(function (r) {
      var sym = String(r[0] || '').trim().toUpperCase();
      if (!sym || sym === '\u2014' || sym.charAt(0) === '=' || alIsFormulaError_(sym)) return;
      var vc = alClassifyVerdict_(r[1]);
      if (vc.isGo) goCount++;
      if (vc.isProxy) proxyCount++;

      var q = quotes[sym] || { stableVerified: false, error: 'Added during fetch — check Kite' };
      var ageLabel = q.ltpAgeSec !== null && q.ltpAgeSec !== undefined ? (Math.max(0, q.ltpAgeSec) + 's') : 'NA';

      if (q.stableVerified) {
        itemLines.push(
          '\u2022 ' + sym + ' ' + vc.tag + ': M30 ORH ' + alFmtPrice_(q.m30Orh) +
          ' | M30 ORL ' + alFmtPrice_(q.m30Orl) +
          ' | LTP ' + alFmtPrice_(q.ltp) + ' (age ' + ageLabel + ', delay=' + q.delayMeta + ')' +
          ' | Verdict: ' + vc.text
        );
      } else {
        itemLines.push(
          '\u2022 ' + sym + ' ' + vc.tag + ': Verify on Kite (' + (q.error || 'Bar pending') + ')' +
          ' | LTP ' + alFmtPrice_(q.ltp) +
          ' | Verdict: ' + vc.text
        );
      }
    });

    if (!itemLines.length) return;

    var lines = [
      'Date: ' + todayStr + ' | Time: ' + Utilities.formatDate(new Date(), AL_TZ_IST, 'HH:mm:ss') + ' IST (2-pass anti-stale verified)',
      'Regime: ' + cfg.market_regime + ' | LoD Cap: ' + lodCapDisplay + ' | Gate: ' + cfg.nifty_death_cross_gate,
      'Summary: ' + goCount + ' GO / ' + itemLines.length + ' Focus' + (proxyCount ? (' (' + proxyCount + ' using DAY-HIGH PROXY — paste Kite M30 ORH into Col G)') : '')
    ];
    if (dayCheck.yearWarning) lines.push(dayCheck.yearWarning);
    lines.push('');
    Array.prototype.push.apply(lines, itemLines);
    lines.push('\nAlerts-only Gmail brief (zero sheet writes): confirm exact M30 ORH & LoD on Zerodha Kite CNC before entry.');

    var subj = 'NSE 09:48 M30 Brief (' + goCount + ' GO / ' + itemLines.length + ' Focus)';
    if (alSendPrivateGmail_(subj, lines.join('\n'))) {
      alMarkSentToday_('AL_SENT_MORNING_DATE', todayStr);
    }
  } finally {
    lock.releaseLock();
  }
}

/**
 * ALERT 2 — 15:08–15:15 PM IST Day-0 50% Cut / T+3 / 10-DMA Close-Check (PRIVATE GMAIL ONLY)
 */
function alertCloseCheck_1510() {
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(10000)) return;
  try {
    var todayStr = alTodayIST_();
    if (alHasSentToday_('AL_SENT_CLOSE_DATE', todayStr)) return;

    var ss = SpreadsheetApp.getActiveSpreadsheet();
    var dayCheck = alCheckTradingDayIST_(ss);
    if (!dayCheck.ok) {
      alSendPrivateGmail_('NSE 15:10 Close-Check Aborted (Fail-Closed)', dayCheck.reason);
      return;
    }
    if (!dayCheck.isTradingDay) return;

    var hhmm = alNowHHMM_();
    if (hhmm < 1505) {
      alScheduleSingleRetryAt_('retryCloseCheck_1510', '15:08:00');
      return;
    }
    if (hhmm > 1525) return;

    var jRng = ss.getRangeByName('JOURNAL_LOG');
    if (!jRng) {
      alSendPrivateGmail_('NSE 15:10 Close-Check Aborted (Fail-Closed)', 'Named Range JOURNAL_LOG is missing.');
      return;
    }

    // Read full Trade Journal A3:Z32 so we include v3.6.1 Trimmed? (Col Y, idx 24) & Current Stop (Col Z, idx 25)
    var jSheet = ss.getSheetByName('Trade Journal');
    var rows = jSheet ? jSheet.getRange('A3:Z32').getDisplayValues() : jRng.getDisplayValues();
    var openLines = [];

    rows.forEach(function (r) {
      var ticker = String(r[2] || '').trim();
      var status = String(r[13] || '').trim().toUpperCase();
      if (!ticker || status !== 'OPEN') return;
      var entry = alFmtMoneyText_(r[4]);
      var initStop = alFmtMoneyText_(r[5]);
      var currStop = r.length > 25 ? alFmtMoneyText_(r[25]) : 'NA';
      var stopStr = (currStop !== 'NA' && currStop !== initStop)
        ? (currStop + ' (Init ' + initStop + ')')
        : initStop;
      var trimmed = r.length > 24 ? String(r[24] || '').trim() : '';
      var days = String(r[10] || '0').trim();
      var cue = String(r[15] || '\u2014').trim();
      var t3 = String(r[16] || '\u2014').trim();
      var trail10 = String(r[17] || '\u2014').trim();
      openLines.push(
        '\u2022 ' + ticker + ' (D' + days + (trimmed ? ', Trim:' + trimmed : '') + '): Entry ' + entry +
        ' | Stop ' + stopStr + ' | Cue: ' + cue + ' | T3: ' + t3 + ' | 10-DMA: ' + trail10
      );
    });

    if (!openLines.length) return; // Zero noise when flat

    // Re-check upper cutoff RIGHT BEFORE sending
    if (alNowHHMM_() > 1525) return;

    var header = dayCheck.yearWarning ? (dayCheck.yearWarning + '\n\n') : '';
    var body = header + 'Open CNC Positions (' + openLines.length + ') — Check before 15:25 IST:\n\n' + openLines.join('\n');
    if (alSendPrivateGmail_('NSE 15:10 Close-Check (' + openLines.length + ' Open)', body)) {
      alMarkSentToday_('AL_SENT_CLOSE_DATE', todayStr);
    }
  } finally {
    lock.releaseLock();
  }
}
