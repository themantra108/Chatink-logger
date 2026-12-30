/**
 * Bridge.gs — v3.8.0 GitHub compute bridge.
 * Apps Script fires repository_dispatch at exact IST times.
 * Python jobs POST results here. This file writes values into the sheet.
 * No service-account keys. Shared secret is a Script Property and a GitHub Actions secret.
 */

var BR = {
  VERSION: 'v3.8.0',
  TZ: 'Asia/Kolkata',
  LIVE_TAB: 'Live_Feed',
  STATUS_TAB: 'Compute_Status'
};

function brProps_() {
  return PropertiesService.getScriptProperties();
}

function brNowIst_() {
  return Utilities.formatDate(new Date(), BR.TZ, 'yyyy-MM-dd HH:mm') + ' IST';
}

function brJson_(obj) {
  return ContentService.createTextOutput(JSON.stringify(obj)).setMimeType(ContentService.MimeType.JSON);
}

function doGet() {
  return brJson_({ ok: true, version: BR.VERSION, service: 'nse-jeff-sun-tracker' });
}

function doPost(e) {
  var lock = LockService.getScriptLock();
  if (!lock.tryLock(30000)) return brJson_({ ok: false, error: 'busy' });
  try {
    var raw = (e && e.postData && e.postData.contents) ? e.postData.contents : '';
    var payload = JSON.parse(raw || '{}');
    var expected = brProps_().getProperty('SHEET_SHARED_SECRET') || '';
    if (!expected || payload.secret !== expected) {
      return brJson_({ ok: false, error: 'unauthorized' });
    }
    var ss = SpreadsheetApp.getActiveSpreadsheet();
    ensureBridgeTabs_(ss);
    if (payload.status === 'SKIPPED') {
      writeComputeStatus_(ss, payload.job || 'unknown', 'SKIPPED', payload.reason || 'Skipped', payload.run_ist || brNowIst_(), payload.delay_label || '');
      return brJson_({ ok: true, wrote: 'status' });
    }
    if (payload.job === 'live') writeLivePayload_(ss, payload);
    else if (payload.job === 'evening') writeEveningPayload_(ss, payload);
    else if (payload.job === 'status') writeComputeStatus_(ss, payload.source_job || 'status', payload.status || 'FAILED', payload.reason || '', payload.run_ist || brNowIst_(), payload.delay_label || '');
    else return brJson_({ ok: false, error: 'unknown job' });
    return brJson_({ ok: true, job: payload.job, status: payload.status || 'OK' });
  } catch (err) {
    try {
      writeComputeStatus_(SpreadsheetApp.getActiveSpreadsheet(), 'bridge', 'FAILED', String(err), brNowIst_(), '');
    } catch (ignore) {}
    return brJson_({ ok: false, error: String(err) });
  } finally {
    lock.releaseLock();
  }
}

function ensureBridgeTabs_(ss) {
  var live = ss.getSheetByName(BR.LIVE_TAB);
  if (!live) live = ss.insertSheet(BR.LIVE_TAB);
  if (!live.isSheetHidden()) live.hideSheet();
  var st = ss.getSheetByName(BR.STATUS_TAB);
  if (!st) st = ss.insertSheet(BR.STATUS_TAB);
  if (String(st.getRange('A1').getValue()).trim() === '') {
    st.getRange('A1:F1').setValues([['Job', 'Last Updated (IST)', 'Status', 'Detail', 'Delay label', 'Version']]);
  }
}

function writeComputeStatus_(ss, job, status, detail, runIst, delayLabel) {
  ensureBridgeTabs_(ss);
  var st = ss.getSheetByName(BR.STATUS_TAB);
  var values = st.getDataRange().getValues();
  var row = -1;
  for (var i = 1; i < values.length; i++) {
    if (String(values[i][0]) === job) { row = i + 1; break; }
  }
  if (row === -1) row = Math.max(2, values.length + 1);
  st.getRange(row, 1, 1, 6).setValues([[job, runIst, status, String(detail || '').slice(0, 300), delayLabel || '', BR.VERSION]]);

  var cfg = ss.getSheetByName('Config_Export');
  if (cfg) {
    if (job === 'live') {
      cfg.getRange('A32:F32').setValues([['Live Yahoo window (GitHub Actions)', runIst, runIst, status, String(detail || '').slice(0, 180), delayLabel || 'Yahoo delayed']]);
    }
    if (job === 'evening' && status !== 'OK') {
      cfg.getRange('B30:B31').setValues([[runIst], [runIst]]);
      cfg.getRange('D30:E31').setValues([[status, String(detail || '').slice(0, 200)], [status, String(detail || '').slice(0, 200)]]);
    }
  }
}

function writeLivePayload_(ss, payload) {
  ensureBridgeTabs_(ss);
  var live = ss.getSheetByName(BR.LIVE_TAB);
  var header = ['Symbol', 'LTP', 'Day High', 'Day Low', 'Volume', 'PVol', 'ATR14', 'SMA50', 'ADR20%', 'Stage2', '1M%', 'Off 52W%', 'Avg ₹ Cr', 'Tier', 'M30 ORH', 'M30 ORL', 'Quote Time', 'VARS', 'VARS vs Nifty'];
  var rows = [header];
  (payload.scanner || []).forEach(function (r) {
    var m30 = r.m30 || {};
    rows.push([
      r.symbol, num_(r.ltp), num_(r.day_high), num_(r.day_low), num_(r.volume), num_(r.pvol),
      num_(r.atr14), num_(r.sma50), num_(r.adr20_pct), r.stage2 || '',
      num_(r.ret_1m_pct), num_(r.off_52w_pct), num_(r.avg_rupee_cr), r.tier || '',
      m30.ok ? num_(m30.m30_orh) : '', m30.ok ? num_(m30.m30_orl) : '',
      r.quote_time || '', num_(r.vars), num_(r.vars_vs_nifty)
    ]);
  });
  live.clearContents();
  live.getRange(1, 1, rows.length, header.length).setValues(rows);

  var nifty = payload.nifty || {};
  live.getRange('U1:V12').setValues([
    ['nifty_ltp', num_(nifty.ltp)],
    ['nifty_sma10', num_(nifty.sma10)],
    ['nifty_sma20', num_(nifty.sma20)],
    ['nifty_sma50', num_(nifty.sma50)],
    ['nifty_atr14', num_(nifty.atr14)],
    ['nifty_ext_atr', num_(nifty.ext_atr)],
    ['nifty_open', num_(nifty.open)],
    ['nifty_prev_close', num_(nifty.prev_close)],
    ['nifty_gap_pct', num_(nifty.gap_pct)],
    ['pause_new_risk', payload.pause_new_risk ? 'YES' : 'NO'],
    ['gap_caution', payload.gap_caution ? 'YES' : 'NO'],
    ['delay_label', payload.delay_label || '']
  ]);

  applyLiveDisplayValues_(ss, payload);
  writeComputeStatus_(ss, 'live', payload.status || 'OK',
    (payload.scanner || []).length + ' symbols | failed ' + ((payload.failed || []).length),
    payload.run_ist || brNowIst_(), payload.delay_label || '');
}

function applyLiveDisplayValues_(ss, payload) {
  var scanner = ss.getSheetByName('Live Auto-Scanner');
  if (scanner) {
    var tickers = scanner.getRange('A3:A38').getValues();
    var bySym = {};
    (payload.scanner || []).forEach(function (r) { bySym[String(r.symbol).toUpperCase()] = r; });
    for (var i = 0; i < tickers.length; i++) {
      var sym = String(tickers[i][0] || '').trim().toUpperCase();
      if (!sym || !bySym[sym]) continue;
      var r = bySym[sym];
      var row = 3 + i;
      // D Stage2, F ADR, G 1M, H off 52w, I LTP, J avg ₹ Cr, K 50DMA, L ATR. C/E/M/N stay formulas.
      scanner.getRange(row, 4).setValue(r.stage2 || '');
      if (isNum_(r.adr20_pct)) scanner.getRange(row, 6).setValue(r.adr20_pct / 100.0);
      if (isNum_(r.ret_1m_pct)) scanner.getRange(row, 7).setValue(r.ret_1m_pct / 100.0);
      if (isNum_(r.off_52w_pct)) scanner.getRange(row, 8).setValue(r.off_52w_pct / 100.0);
      if (isNum_(r.ltp)) scanner.getRange(row, 9).setValue(r.ltp);
      if (isNum_(r.avg_rupee_cr)) scanner.getRange(row, 10).setValue(r.avg_rupee_cr);
      if (isNum_(r.sma50)) scanner.getRange(row, 11).setValue(r.sma50);
      if (isNum_(r.atr14)) scanner.getRange(row, 12).setValue(r.atr14);
    }
  }

  var exec = ss.getSheetByName('9:45 AM Execution');
  if (exec) {
    var q = exec.getRange('A4:A18').getValues();
    var map = {};
    (payload.scanner || []).forEach(function (r) { map[String(r.symbol).toUpperCase()] = r; });
    for (var j = 0; j < q.length; j++) {
      var t = String(q[j][0] || '').trim().toUpperCase();
      if (!t || !map[t]) continue;
      var item = map[t];
      var er = 4 + j;
      if (isNum_(item.pvol)) exec.getRange(er, 3).setValue(item.pvol);
      if (isNum_(item.day_high)) exec.getRange(er, 8).setValue(item.day_high);
      if (isNum_(item.day_low)) exec.getRange(er, 9).setValue(item.day_low);
    }
  }

  var dash = ss.getSheetByName('Dashboard & Sizing');
  var nifty = payload.nifty || {};
  if (dash) {
    if (isNum_(nifty.ltp)) dash.getRange('B18').setValue(nifty.ltp);
    if (isNum_(nifty.sma20)) dash.getRange('B19').setValue(nifty.sma20);
    if (isNum_(nifty.sma50)) dash.getRange('B20').setValue(nifty.sma50);
    if (isNum_(nifty.ext_atr)) {
      // Snapshot formulas compute extension in B22; live gates read B23. Write the computed extension to both display cells' source.
      dash.getRange('B22').setValue(nifty.ext_atr);
    }
    if (isNum_(nifty.open) && isNum_(nifty.prev_close) && nifty.prev_close) {
      var gap = nifty.open / nifty.prev_close - 1;
      var th = 0.015;
      try {
        var thCell = ss.getSheetByName('Rules & Screens').getRange('H113').getValue();
        if (isNum_(thCell)) th = thCell > 1 ? thCell / 100 : thCell;
      } catch (ignore) {}
      var gapTxt = (gap * 100).toFixed(2) + '% (open ' + nifty.open + ' vs prev close ' + nifty.prev_close + ')' +
        (gap > th ? ' — CAUTION: NIFTY GAP UP > threshold (R426)' : ' — no gap-up caution');
      // Snapshot row for the R426 gap reading is Dashboard & Sizing B58.
      dash.getRange('B58').setValue(gapTxt);
    }
  }
}

function writeEveningPayload_(ss, payload) {
  var a = payload.analysis || {};
  var runIst = payload.run_ist || brNowIst_();
  if (payload.status !== 'OK') {
    writeComputeStatus_(ss, 'evening', payload.status || 'FAILED', payload.reason || 'Evening job failed', runIst, payload.delay_label || '');
    return;
  }
  writeDiaryFromAnalysis_(ss, a);
  writeScanFromAnalysis_(ss, a, runIst, payload.source || 'GitHub Actions + Yahoo EOD');
  writeHeartbeatFromAnalysis_(ss, a, runIst, payload.source || 'GitHub Actions + Yahoo EOD');
  writeCacheFromPayload_(ss, payload, a, runIst);
  writeComputeStatus_(ss, 'evening', 'OK',
    'Coverage ' + a.valid_n + '/' + a.uniN + ' | candidates ' + ((a.candidates || []).length),
    runIst, payload.delay_label || '');
}

function writeDiaryFromAnalysis_(ss, a) {
  var ws = ss.getSheetByName('Market Diary');
  if (!ws) return;
  var vals = ws.getRange('A3:J32').getValues();
  var target = -1, firstBlank = -1;
  for (var i = 0; i < 30; i++) {
    var raw = vals[i][0];
    var key = dateKey_(raw);
    if (key === a.asOf) { target = i; break; }
    var blank = (raw === '' || raw === null || String(raw).trim() === '');
    if (blank && firstBlank === -1) firstBlank = i;
  }
  if (target === -1) target = firstBlank;
  if (target === -1) return;
  var row = target + 3;
  var existing = vals[target];
  var isBlank = function (idx) { return existing[idx] === '' || existing[idx] === null || String(existing[idx]).trim() === ''; };
  var items = [
    [0, a.asOf], [1, a.niftyClose], [2, a.regime], [3, (a.pct20 || 0) / 100.0],
    [4, a.nh], [5, a.nl], [7, a.ewRatio],
    [8, 'GitHub Actions/Yahoo EOD (n=' + a.valid_n + '/' + a.uniN + ')'],
    [9, a.notes]
  ];
  items.forEach(function (it) {
    if (it[1] !== null && it[1] !== undefined && it[1] !== '' && isBlank(it[0])) {
      ws.getRange(row, it[0] + 1).setValue(it[1]);
    }
  });
  if (a.niftyStreak !== null && a.niftyStreak !== undefined) {
    if (String(ws.getRange('K2').getValue()).trim() === '') ws.getRange('K2').setValue('Nifty Up-Day Streak (Auto)');
    ws.getRange(row, 11).setValue(a.niftyStreak);
  }
}

function writeScanFromAnalysis_(ss, a, runIst, source) {
  var ws = ss.getSheetByName('Scan Candidates');
  if (!ws) throw new Error('Scan Candidates tab missing');
  if (ws.getMaxColumns() < 29) ws.insertColumnsAfter(ws.getMaxColumns(), 29 - ws.getMaxColumns());
  ws.getRange('A2:J2').setValues([['Data As-Of', a.asOf, 'Run Time (IST)', runIst, 'Universe Coverage',
    a.valid_n + '/' + a.uniN + ' (' + (a.failNote || '') + ')', 'Active Regime', "='Dashboard & Sizing'!B11", 'Source', source]]);
  ws.getRange('A6:N65').setValues(a.candMat);
  ws.getRange('P6:V30').setValues(a.indMat);
  ws.getRange('W5:X65').setValues(a.rsMat);
  ws.getRange('Z4').setValue('Jeff Sun Screen Flags (v3.8.0 — *R90/R95 exclude float & mcap; unavailable in Yahoo chart API)');
  ws.getRange('Z5:AC65').setValues(a.screenMat);
}

function writeHeartbeatFromAnalysis_(ss, a, runIst, source) {
  var ws = ss.getSheetByName('Config_Export');
  if (!ws) return;
  ws.getRange('A30:F31').setValues([
    ['Evening Breadth & Market Diary (GitHub Actions)', runIst, a.asOf, 'OK',
      a.valid_n + '/' + a.uniN + ' fetched | >20D ' + a.pct20 + '% | >50D ' + a.pct50 + '% | Net NH/NL ' + (a.nh - a.nl), source],
    ['Nifty 500 Industry & Candidate Scan (GitHub Actions)', runIst, a.asOf, 'OK',
      ((a.candidates || []).length) + ' Stage-2 candidates | ' + ((a.industries || []).length) + ' industries ranked (' + (a.failNote || '') + ')', source]
  ]);
}

function writeCacheFromPayload_(ss, payload, a, runIst) {
  var ws = ensureHiddenTab_(ss, 'EOD_Cache');
  var header = ['Symbol', 'Industry', 'Last Bar Date', 'Close', '50-DMA', '200-DMA', 'ATR14', '20D ADR%', 'Avg Volume 20D', 'Avg ₹ Volume 20D', 'Status'];
  var out = [
    ['EOD CACHE — written by GitHub Actions ' + BR.VERSION + '. Do not edit.'],
    ['Updated (IST)', runIst, 'Data As-Of', a.asOf, 'Coverage', a.valid_n + '/' + a.uniN],
    header
  ];
  (payload.cache || []).forEach(function (r) {
    out.push([r.Symbol || '', r.Industry || '', r.Date || '', num_(r.Close), num_(r.SMA50), num_(r.SMA200),
      num_(r.ATR14), isNum_(r.ADR20_pct) ? r.ADR20_pct / 100.0 : '', num_(r.AvgVol20), num_(r.AvgRupeeVol20), r.Status || '']);
  });
  ws.clearContents();
  ws.getRange(1, 1, out.length, header.length).setValues(out);
}

function num_(v) {
  return (typeof v === 'number' && isFinite(v)) ? v : '';
}

function isNum_(v) {
  return typeof v === 'number' && isFinite(v);
}

/** Fire a GitHub repository_dispatch. PAT lives in Script Properties. */
function dispatchGithub_(eventType, clientPayload) {
  var props = brProps_();
  var token = props.getProperty('GITHUB_PAT');
  var repo = props.getProperty('GITHUB_REPO') || 'themantra108/nse-jeff-sun-tracker';
  if (!token) throw new Error('GITHUB_PAT Script Property is missing.');
  var url = 'https://api.github.com/repos/' + repo + '/dispatches';
  var resp = UrlFetchApp.fetch(url, {
    method: 'post',
    muteHttpExceptions: true,
    contentType: 'application/json',
    headers: {
      Authorization: 'Bearer ' + token,
      Accept: 'application/vnd.github+json',
      'X-GitHub-Api-Version': '2022-11-28'
    },
    payload: JSON.stringify({ event_type: eventType, client_payload: clientPayload || {} })
  });
  var code = resp.getResponseCode();
  if (code !== 204 && code !== 200) {
    throw new Error('GitHub dispatch failed HTTP ' + code + ': ' + resp.getContentText().slice(0, 200));
  }
}

function dispatchLiveMorning() { dispatchLiveWindow_('morning'); }
function dispatchLiveClose() { dispatchLiveWindow_('close'); }

function dispatchLiveWindow_(windowName) {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var gate = alCheckTradingDayIST_(ss);
  if (!gate.ok) {
    writeComputeStatus_(ss, 'live', 'FAILED', gate.reason, brNowIst_(), '');
    return;
  }
  if (!gate.isTradingDay) return;
  try {
    dispatchGithub_('nse_live', { window: windowName, requested_ist: brNowIst_() });
    writeComputeStatus_(ss, 'live', 'DISPATCHED', 'GitHub live job requested (' + windowName + ')', brNowIst_(), 'Waiting for delayed Yahoo write-back');
  } catch (e) {
    writeComputeStatus_(ss, 'live', 'FAILED', String(e), brNowIst_(), '');
    sendAlert_('FAILED', 'Live dispatch failed: ' + e);
  }
}

function dispatchEvening() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var gate = checkTradingDay_(ss);
  if (!gate.holidaysLoaded) {
    writeComputeStatus_(ss, 'evening', 'FAILED', gate.reason, brNowIst_(), '');
    sendAlert_('FAILED', gate.reason);
    return;
  }
  if (!gate.ok) return;
  try {
    dispatchGithub_('nse_evening', { requested_ist: brNowIst_() });
    writeComputeStatus_(ss, 'evening', 'DISPATCHED', 'GitHub evening job requested', brNowIst_(), '');
  } catch (e) {
    writeComputeStatus_(ss, 'evening', 'FAILED', String(e), brNowIst_(), '');
    sendAlert_('FAILED', 'Evening dispatch failed: ' + e);
  }
}

/** Visible fallback when a scheduled write-back never arrived. */
function watchdogMissedRuns() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  ensureBridgeTabs_(ss);
  var st = ss.getSheetByName(BR.STATUS_TAB);
  var values = st.getDataRange().getValues();
  var now = new Date();
  var staleMin = 25;
  for (var i = 1; i < values.length; i++) {
    var job = String(values[i][0] || '');
    var stamp = String(values[i][1] || '');
    var status = String(values[i][2] || '');
    if (!job || !stamp) continue;
    var parsed = parseIstStamp_(stamp);
    if (!parsed) continue;
    var ageMin = (now.getTime() - parsed.getTime()) / 60000;
    if ((status === 'DISPATCHED' || status === 'OK') && ageMin > staleMin && status === 'DISPATCHED') {
      writeComputeStatus_(ss, job, 'MISSED', 'No write-back within ' + staleMin + ' min of dispatch (' + stamp + ')', brNowIst_(), '');
    }
  }
}

function parseIstStamp_(stamp) {
  var m = String(stamp).match(/^(\d{4}-\d{2}-\d{2}) (\d{2}):(\d{2})/);
  if (!m) return null;
  return new Date(m[1] + 'T' + m[2] + ':' + m[3] + ':00+05:30');
}

function installDisplayLookups() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  ensureBridgeTabs_(ss);
  SpreadsheetApp.getUi().alert('Live_Feed and Compute_Status are ready. Live jobs write scanner, 9:45 high/low/PVol and Nifty quote values. Verdict formulas stay on the sheet.');
}
