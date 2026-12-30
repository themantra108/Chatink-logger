/**
 * Menu.gs — "Jeff Sun Ops" Custom Menu (v3.7.1)
 * Project: NSE Swing Trading Tracker — Jeff Sun Workflow
 *
 * Safe, confirm-gated sheet helpers:
 *   1) Promote Scan Candidate -> Focus List (never overwrites non-empty rows)
 *   2) Log Execution Row -> Trade Journal (appends to first empty row; never touches formula columns)
 *   3) Run Evening Job Now / Send Weekly Review Now
 */

function onOpen() {
  SpreadsheetApp.getUi()
    .createMenu('Jeff Sun Ops')
    .addItem('Promote Scan Candidate -> Focus List', 'promoteCandidateToFocus')
    .addItem('Log Execution Row -> Trade Journal', 'logExecutionToJournal')
    .addSeparator()
    .addItem('Run Evening Job Now', 'runEveningNow')
    .addItem('Run Live Refresh Now', 'dispatchLiveMorning')
    .addItem('Send Weekly Review Now', 'runWeeklyReviewNow')
    .addToUi();
}

/**
 * Promotes the selected row (6..65) on Scan Candidates into the first empty slot
 * in Focus & Watchlist (rows 3..5). Asks confirmation and never overwrites non-empty rows.
 */
function promoteCandidateToFocus() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var ui = SpreadsheetApp.getUi();
  var active = ss.getActiveSheet();
  if (!active || active.getName() !== 'Scan Candidates') {
    ui.alert('Select a candidate row (6–65) on the "Scan Candidates" tab first.');
    return;
  }

  var row = active.getActiveCell().getRow();
  if (row < 6 || row > 65) {
    ui.alert('Selected row (' + row + ') is outside candidate rows 6–65.');
    return;
  }

  var vals = active.getRange(row, 1, 1, 14).getValues()[0];
  var sym = String(vals[1] || '').trim().toUpperCase();
  if (!sym) {
    ui.alert('Row ' + row + ' has no symbol in Column B.');
    return;
  }
  var industry = String(vals[2] || '').trim();
  var closePx = vals[3];
  var ext50 = vals[6];

  var focus = ss.getSheetByName('Focus & Watchlist');
  if (!focus) {
    ui.alert('Tab "Focus & Watchlist" not found.');
    return;
  }

  // Focus List slots are rows 3..5 (row 6 is Total Focus List)
  var existing = focus.getRange('A3:A5').getValues();
  var targetRow = -1;
  for (var i = 0; i < existing.length; i++) {
    var cur = String(existing[i][0] || '').trim().toUpperCase();
    if (cur === sym) {
      ui.alert(sym + ' is already on the Focus List (row ' + (3 + i) + ').');
      return;
    }
    if (!cur && targetRow === -1) targetRow = 3 + i;
  }

  if (targetRow === -1) {
    ui.alert('Focus List (rows 3–5) is full. Clear a slot manually before promoting ' + sym + '.');
    return;
  }

  var resp = ui.alert(
    'Promote to Focus List',
    'Add ' + sym + ' (' + (industry || 'No industry') + ', Close ' + closePx + ', 50D Ext ' + ext50 + ') to Focus & Watchlist row ' + targetRow + '?\n\nRemember to set Trigger, Chart Gate, Earnings Check Date, and Gap Resistance manually.',
    ui.ButtonSet.YES_NO
  );
  if (resp !== ui.Button.YES) return;

  // Double-check slot is still empty before writing
  if (String(focus.getRange(targetRow, 1).getValue() || '').trim() !== '') {
    ui.alert('Aborted: row ' + targetRow + ' is no longer empty.');
    return;
  }

  focus.getRange(targetRow, 1).setValue(sym);
  focus.getRange(targetRow, 2).setValue('Scan Candidates');
  if (closePx !== '') focus.getRange(targetRow, 3).setValue(closePx);
  if (ext50 !== '') focus.getRange(targetRow, 4).setValue(ext50);
  if (industry) focus.getRange(targetRow, 13).setValue(industry);
  ui.alert('Promoted ' + sym + ' to Focus & Watchlist row ' + targetRow + '.');
}

/**
 * Logs the selected row (4..18) on "9:45 AM Execution" into the first empty row
 * of "Trade Journal" (rows 3..32). Asks confirmation and never overwrites non-empty rows
 * or formula columns (G, K, L, M, P, Q, R, T, W).
 */
function logExecutionToJournal() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var ui = SpreadsheetApp.getUi();
  var active = ss.getActiveSheet();
  if (!active || active.getName() !== '9:45 AM Execution') {
    ui.alert('Select a queue row (4–18) on the "9:45 AM Execution" tab first.');
    return;
  }

  var row = active.getActiveCell().getRow();
  if (row < 4 || row > 18) {
    ui.alert('Selected row (' + row + ') is outside execution rows 4–18.');
    return;
  }

  var rVals = active.getRange(row, 1, 1, 15).getValues()[0];
  var rDisp = active.getRange(row, 1, 1, 15).getDisplayValues()[0];
  var sym = String(rVals[0] || '').trim().toUpperCase();
  if (!sym || sym === '\u2014') {
    ui.alert('Row ' + row + ' has no ticker in Column A.');
    return;
  }

  var verdict = String(rDisp[1] || '').trim();
  var pvol = rVals[2];
  var ltp = rVals[4];
  var trigger = rVals[6];
  var entryPx = (typeof trigger === 'number' && isFinite(trigger) && trigger > 0) ? trigger : ltp;
  var stopPx = rVals[8];
  var qty = rVals[9];

  var tj = ss.getSheetByName('Trade Journal');
  if (!tj) {
    ui.alert('Tab "Trade Journal" not found.');
    return;
  }

  var tickers = tj.getRange('C3:C32').getValues();
  var targetRow = -1;
  for (var i = 0; i < tickers.length; i++) {
    if (String(tickers[i][0] || '').trim() === '') {
      targetRow = 3 + i;
      break;
    }
  }
  if (targetRow === -1) {
    ui.alert('Trade Journal (rows 3–32) is full. Archive closed trades before logging a new entry.');
    return;
  }

  var dash = ss.getSheetByName('Dashboard & Sizing');
  var regime = dash ? String(dash.getRange('B11').getDisplayValue() || '').trim() : '';
  var lodCap = dash ? dash.getRange('B13').getDisplayValue() : '';
  var todayStr = Utilities.formatDate(new Date(), 'Asia/Kolkata', 'yyyy-MM-dd');

  var msg = 'Log OPEN trade to Trade Journal row ' + targetRow + '?\n\n' +
    'Ticker: ' + sym + '\n' +
    'Entry Date: ' + todayStr + '\n' +
    'Entry: ' + entryPx + ' | Stop (LoD): ' + stopPx + ' | Qty: ' + qty + '\n' +
    'Regime: ' + regime + ' | Entry RVOL: ' + rDisp[2] + '\n' +
    'Verdict: ' + verdict;
  var resp = ui.alert('Log Execution -> Trade Journal', msg, ui.ButtonSet.YES_NO);
  if (resp !== ui.Button.YES) return;

  // Double-check target row is still empty before writing
  if (String(tj.getRange(targetRow, 3).getValue() || '').trim() !== '') {
    ui.alert('Aborted: Trade Journal row ' + targetRow + ' is no longer empty.');
    return;
  }

  // Write ONLY manual input cells (never touch formula columns G, K, L, M, P, Q, R, T, W)
  tj.getRange(targetRow, 2).setValue(todayStr);        // Col B: Entry Date
  tj.getRange(targetRow, 3).setValue(sym);             // Col C: Ticker
  tj.getRange(targetRow, 4).setValue('9:45 ORH');      // Col D: Screen
  if (entryPx !== '') tj.getRange(targetRow, 5).setValue(entryPx); // Col E: Entry
  if (stopPx !== '') tj.getRange(targetRow, 6).setValue(stopPx);   // Col F: Stop (LoD)
  if (qty !== '') tj.getRange(targetRow, 8).setValue(qty);         // Col H: Qty
  tj.getRange(targetRow, 14).setValue('Open');         // Col N: Status
  if (lodCap) tj.getRange(targetRow, 21).setValue(lodCap);         // Col U: Entry LoD Cap
  if (regime) tj.getRange(targetRow, 22).setValue(regime);         // Col V: Market Regime
  if (pvol !== '') tj.getRange(targetRow, 24).setValue(pvol);      // Col X: Entry RVOL
  tj.getRange(targetRow, 25).setValue('N');            // Col Y: Trimmed? (Y/N)
  if (stopPx !== '') tj.getRange(targetRow, 26).setValue(stopPx);  // Col Z: Current Stop

  ui.alert('Logged ' + sym + ' as Open in Trade Journal row ' + targetRow + '. Verify exact Kite fill price & Qty.');
}
