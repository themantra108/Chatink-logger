/**
 * Weekly.gs — Sunday ~19:00 IST Gmail Weekend Review (v3.7.1; v3.7.3 adds the R428 win-rate audit line)
 * Project: NSE Swing Trading Tracker — Jeff Sun Workflow
 *
 * Prefills Jeff Sun's 6 weekend review questions (Guide R220 & Trade Journal A66:D73)
 * plus performance stats, Nifty regime/extension, and the sheet's STCG tax reserve text note
 * (verbatim; never asserts or invents a tax rate). Handles an empty journal gracefully.
 *
 * STRICTLY READ-ONLY ON SHEET. Gmail only to ALERT_EMAIL or Session.getEffectiveUser().
 * Scheduled by unified setup() in Code.gs (Sunday ~19:00 IST).
 */

var WK_TZ = 'Asia/Kolkata';

/** Trigger entry point (Sunday ~19:00 IST). */
function weeklyReviewJob() {
  wkRunWeeklyReview_(false);
}

/** Manual test entry point (bypasses already-sent-today guard). */
function runWeeklyReviewNow() {
  wkRunWeeklyReview_(true);
}

function wkRunWeeklyReview_(force) {
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(10000)) return;
  try {
    var todayStr = Utilities.formatDate(new Date(), WK_TZ, 'yyyy-MM-dd');
    var props = PropertiesService.getScriptProperties();
    if (!force && props.getProperty('WK_SENT_DATE') === todayStr) return;

    var ss = SpreadsheetApp.getActiveSpreadsheet();
    var body = wkBuildReviewBody_(ss, todayStr);
    var to = props.getProperty('ALERT_EMAIL') || Session.getEffectiveUser().getEmail();
    if (!to) {
      Logger.log('Weekly review not sent: no ALERT_EMAIL or effective user email.');
      return;
    }

    var subj = '[NSE Tracker] Weekend Review — ' + todayStr + ' (Guide R220)';
    MailApp.sendEmail(to, subj, body);
    if (!force) props.setProperty('WK_SENT_DATE', todayStr);
    Logger.log('Weekly review sent to ' + to);
  } finally {
    lock.releaseLock();
  }
}

function wkBuildReviewBody_(ss, todayStr) {
  var dash = ss.getSheetByName('Dashboard & Sizing');
  var tj = ss.getSheetByName('Trade Journal');
  var todayTab = ss.getSheetByName('TODAY');

  // --- Market regime & situational snapshot ---
  var regime = dash ? String(dash.getRange('B11').getDisplayValue() || 'NA').trim() : 'NA';
  var niftyExt = dash ? String(dash.getRange('B23').getDisplayValue() || 'NA').trim() : 'NA';
  var niftyExtStatus = dash ? String(dash.getRange('B50').getDisplayValue() || 'NA').trim() : 'NA';
  var breadthCue = dash ? String(dash.getRange('B51').getDisplayValue() || 'NA').trim() : 'NA';
  var deathCross = dash ? String(dash.getRange('B32').getDisplayValue() || 'NA').trim() : 'NA';
  var upStreak = todayTab ? String(todayTab.getRange('B24').getDisplayValue() || 'NA').trim() : 'NA';
  var stcgNote = dash ? String(dash.getRange('A62').getDisplayValue() || '').trim() : '';
  // v3.7.3 (Guide R428): win-rate audit line computed by Dashboard & Sizing B67.
  var winAudit = dash ? String(dash.getRange('B67').getDisplayValue() || '').trim() : '';

  // --- Compute journal stats directly from Trade Journal A3:Z32 (empty-safe) ---
  var closed = [];
  var openCount = 0;
  if (tj) {
    var rows = tj.getRange('A3:Z32').getValues();
    rows.forEach(function (r) {
      var ticker = String(r[2] || '').trim();
      var status = String(r[13] || '').trim().toUpperCase();
      if (!ticker) return;
      if (status === 'OPEN') { openCount++; return; }
      if (status === 'CLOSED') {
        var pnl = typeof r[11] === 'number' && isFinite(r[11]) ? r[11] : null;
        var rr = typeof r[12] === 'number' && isFinite(r[12]) ? r[12] : null;
        closed.push({
          ticker: ticker,
          pnl: pnl,
          r: rr,
          grade: String(r[18] || '').trim(),
          regime: String(r[21] || '').trim(),
          industry: String(r[22] || '').trim()
        });
      }
    });
  }

  var nClosed = closed.length;
  var wins = closed.filter(function (x) { return x.pnl !== null && x.pnl > 0; });
  var losses = closed.filter(function (x) { return x.pnl !== null && x.pnl <= 0; });
  var winRateStr = nClosed > 0 ? ((wins.length / nClosed) * 100).toFixed(1) + '% (' + wins.length + '/' + nClosed + ')' : 'No closed trades yet';

  var rVals = closed.map(function (x) { return x.r; }).filter(function (x) { return x !== null; });
  var winRs = wins.map(function (x) { return x.r; }).filter(function (x) { return x !== null; });
  var lossRs = losses.map(function (x) { return x.r; }).filter(function (x) { return x !== null; });

  var avg = function (arr) {
    if (!arr.length) return null;
    var s = 0;
    for (var i = 0; i < arr.length; i++) s += arr[i];
    return s / arr.length;
  };
  var avgR = avg(rVals);
  var avgWinR = avg(winRs);
  var avgLossR = avg(lossRs);
  var maxWinR = rVals.length ? Math.max.apply(null, rVals) : null;
  var maxLossR = rVals.length ? Math.min.apply(null, rVals) : null;
  var wlsrStr = (avgWinR !== null && avgLossR !== null && avgLossR < 0)
    ? (avgWinR / Math.abs(avgLossR)).toFixed(2) + 'x (Avg Win +' + avgWinR.toFixed(2) + 'R / Avg Loss ' + avgLossR.toFixed(2) + 'R)'
    : 'Need at least 1 win and 1 loss';

  var maxLoseStreak = 0, curStreak = 0;
  closed.forEach(function (x) {
    if (x.pnl !== null && x.pnl <= 0) {
      curStreak++;
      if (curStreak > maxLoseStreak) maxLoseStreak = curStreak;
    } else if (x.pnl !== null && x.pnl > 0) {
      curStreak = 0;
    }
  });

  var totalPnl = 0;
  closed.forEach(function (x) { if (x.pnl !== null) totalPnl += x.pnl; });

  // --- Read checklist answers from Trade Journal A66:D73 ---
  var checklistLines = [];
  if (tj) {
    var cl = tj.getRange('A68:D73').getDisplayValues();
    cl.forEach(function (r) {
      var num = String(r[0] || '').trim();
      var q = String(r[1] || '').trim();
      var fromJ = String(r[2] || '').trim();
      var note = String(r[3] || '').trim();
      if (num || q) {
        checklistLines.push(num + '. ' + q);
        checklistLines.push('   Journal: ' + (fromJ || '—') + (note ? (' | Your note: ' + note) : ''));
      }
    });
  }
  if (!checklistLines.length) {
    checklistLines = [
      '1. What is my win rate? -> ' + winRateStr,
      '2. What is my WLSR? -> ' + wlsrStr,
      '3. Which one underperformed? -> ' + (nClosed ? 'Review win rate vs WLSR above' : 'No closed trades yet'),
      '4. Deep review of trades: reasons for underperformance & plan for improvement -> (Manual)',
      '5. Define your goal for the coming week -> (Manual)',
      '6. Target it relentlessly in the coming week -> (Manual)'
    ];
  }

  var lines = [
    'NSE SWING TRADING TRACKER — WEEKEND REVIEW (' + todayStr + ')',
    '============================================================',
    '',
    '1. JOURNAL STATS (Closed: ' + nClosed + ' | Open: ' + openCount + ')',
    '   - Win Rate:        ' + winRateStr,
    '   - WLSR:            ' + wlsrStr,
    '   - Avg Realized R:  ' + (avgR !== null ? avgR.toFixed(2) + 'R' : '—'),
    '   - Max Win / Loss:  ' + (maxWinR !== null ? maxWinR.toFixed(2) + 'R' : '—') + ' / ' + (maxLossR !== null ? maxLossR.toFixed(2) + 'R' : '—'),
    '   - Longest Loss Stk:' + ' ' + maxLoseStreak,
    '   - Net P&L (est.):  \u20b9' + totalPnl.toFixed(2),
    '   - Win-Rate Audit:  ' + (winAudit || '—'),
    '',
    '2. NIFTY REGIME & EXTENSION',
    '   - Active Regime:   ' + regime,
    '   - Nifty 50D Ext:   ' + niftyExt + ' (' + niftyExtStatus + ')',
    '   - Breadth >20-DMA: ' + breadthCue,
    '   - Death Cross Gate:' + ' ' + deathCross,
    '   - Up-Day Streak:   ' + upStreak,
    '',
    '3. JEFF SUN WEEKEND CHECKLIST (Guide R220 — Trade Journal A66:D73)'
  ];
  Array.prototype.push.apply(lines, checklistLines);

  lines.push('');
  lines.push('4. TAX RESERVE REMINDER');
  lines.push('   ' + (stcgNote || 'Keep cash aside for Indian short-term capital gains tax on realized CNC gains before treating profits as free capital. (Text note only; no rate is assumed.)'));
  lines.push('');
  lines.push('Sheet: ' + ss.getUrl());
  return lines.join('\n');
}
