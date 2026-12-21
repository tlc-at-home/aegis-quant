/* ============================================================================
   AEGIS QUANT v3.1.1 — FORMATTERS, SAFE DOM BUILDER & SORT COMPARATORS
   ============================================================================ */

export const OFFICIAL_HLP_TESTNET = '0xa15099a30bbf2e68942d6f4c43d70d04faeab0a0';
export const OFFICIAL_HLP_MAINNET = '0xdfc24b077bc1425ad1dea75bcb6f8158e10df303';

const SORT_COLLATOR = new Intl.Collator(undefined, {
  numeric: true,
  sensitivity: 'base',
});

export function toFiniteNumber(val) {
  if (val === null || val === undefined || typeof val === 'boolean') return null;
  if (typeof val === 'string') {
    if (val.trim() === '') return null;
  } else if (typeof val !== 'number') {
    return null;
  }
  const n = Number(val);
  return Number.isFinite(n) ? n : null;
}

export function fmtUsd(val, decimals = 2) {
  const num = Number(val || 0);
  const sign = num < 0 ? '-' : '';
  return (
    sign +
    '$' +
    Math.abs(num).toLocaleString('en-US', {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    })
  );
}

export function fmtCompactUsd(val) {
  const n = toFiniteNumber(val);
  if (n === null) return '—';
  const abs = Math.abs(n);
  const sign = n < 0 ? '-' : '';
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(2)}M`;
  return fmtUsd(n, 2);
}

export function isOfficialHlpAddress(rawAddr) {
  const norm = String(rawAddr || '').trim().toLowerCase();
  return norm === OFFICIAL_HLP_TESTNET || norm === OFFICIAL_HLP_MAINNET;
}

export function fmtSignedUsd(val, decimals = 2) {
  const num = toFiniteNumber(val);
  if (num === null) return '—';
  const eps = 0.5 * Math.pow(10, -decimals);
  if (Math.abs(num) < eps) {
    return (
      '$' +
      (0).toLocaleString('en-US', {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals,
      })
    );
  }
  const sign = num > 0 ? '+' : '-';
  return (
    sign +
    '$' +
    Math.abs(num).toLocaleString('en-US', {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    })
  );
}

export function fmtSignedPct(pct, decimals = 2) {
  const n = toFiniteNumber(pct);
  if (n === null) return null;
  const eps = 0.5 * Math.pow(10, -decimals);
  if (Math.abs(n) < eps) return `${(0).toFixed(decimals)}%`;
  const sign = n > 0 ? '+' : '-';
  return `${sign}${Math.abs(n).toFixed(decimals)}%`;
}

export function pnlToneClass(val, eps = 0.005) {
  const n = toFiniteNumber(val);
  if (n === null) return 'pnl-flat';
  if (n >= eps) return 'pnl-pos';
  if (n <= -eps) return 'pnl-neg';
  return 'pnl-flat';
}

export function fmtSignedPnlUsd(val) {
  const num = toFiniteNumber(val);
  if (num === null) return '—';
  const abs = Math.abs(num);
  if (abs < 0.00005) return '$0.00';
  if (abs < 0.005) {
    const sign = num > 0 ? '+' : '-';
    return `${sign}$${abs.toFixed(4)}`;
  }
  return fmtSignedUsd(num, 2);
}

export function fmtPnlCellPct(pnlUsdc, pnlPct) {
  const numPnl = toFiniteNumber(pnlUsdc);
  const numPct = toFiniteNumber(pnlPct);
  if (numPnl === null || numPct === null) return null;
  if (Math.abs(numPnl) < 0.00005) return '0.00%';
  const absPct = Math.abs(numPct);
  if (absPct < 0.00005) return '0.00%';
  if (absPct < 0.005) {
    const sign = numPct > 0 ? '+' : '-';
    return `${sign}${absPct.toFixed(3)}%`;
  }
  return fmtSignedPct(numPct, 2);
}

export function pnlCellToneClass(val) {
  return pnlToneClass(val, 0.00005);
}

export function fmtPrice(px) {
  const n = Number(px || 0);
  if (n === 0) return '$0.00';
  if (n >= 1000) return fmtUsd(n, 2);
  if (n >= 1) return fmtUsd(n, 4);
  return '$' + n.toFixed(6);
}

export function fmtPct(fracOrPct, isFraction = true, decimals = 1) {
  const v = (toFiniteNumber(fracOrPct) ?? 0) * (isFraction ? 100.0 : 1.0);
  const eps = 0.5 * Math.pow(10, -decimals);
  if (Math.abs(v) < eps) return `${(0).toFixed(decimals)}%`;
  const sign = v > 0 ? '+' : '-';
  return `${sign}${Math.abs(v).toFixed(decimals)}%`;
}

export function getLocalTzAbbrev(dateObj) {
  try {
    const parts = new Intl.DateTimeFormat(undefined, { timeZoneName: 'short' }).formatToParts(dateObj);
    const tzPart = parts.find((p) => p.type === 'timeZoneName');
    if (tzPart && tzPart.value) return tzPart.value;
  } catch (_) {}
  const offsetMin = -dateObj.getTimezoneOffset();
  const sign = offsetMin >= 0 ? '+' : '-';
  const absMin = Math.abs(offsetMin);
  const hh = String(Math.floor(absMin / 60)).padStart(2, '0');
  const mm = String(absMin % 60).padStart(2, '0');
  return mm === '00' ? `GMT${sign}${hh}` : `GMT${sign}${hh}:${mm}`;
}

const NUMERIC_TS_RE = /^[+-]?\d+(\.\d+)?$/;
const NAIVE_ISO_TS_RE = /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?$/;
const SPACE_ISO_TZ_RE = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})$/i;

function parseTimestampMs(raw) {
  if (raw === null || raw === undefined || typeof raw === 'boolean') return null;
  if (raw instanceof Date) {
    const ms = raw.getTime();
    return Number.isFinite(ms) && ms > 0 ? ms : null;
  }
  if (typeof raw === 'number') {
    return Number.isFinite(raw) && raw > 0 ? raw : null;
  }
  if (typeof raw === 'string') {
    const s = raw.trim();
    if (!s) return null;
    if (NUMERIC_TS_RE.test(s)) {
      const n = Number(s);
      return Number.isFinite(n) && n > 0 ? n : null;
    }
    let normalized = s;
    if (NAIVE_ISO_TS_RE.test(s)) {
      normalized = `${s.replace(' ', 'T')}Z`;
    } else if (SPACE_ISO_TZ_RE.test(s)) {
      normalized = s.replace(' ', 'T');
    }
    const parsed = Date.parse(normalized);
    return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
  }
  return null;
}

export function fmtLocalTime(tsMs, emptyFallback = '—') {
  const ms = parseTimestampMs(tsMs);
  if (ms === null) return emptyFallback;
  const d = new Date(ms);
  if (Number.isNaN(d.getTime())) return emptyFallback;
  const yyyy = String(d.getFullYear()).padStart(4, '0');
  const mm = String(d.getMonth() + 1).padStart(2, '0');
  const dd = String(d.getDate()).padStart(2, '0');
  const hh = String(d.getHours()).padStart(2, '0');
  const mi = String(d.getMinutes()).padStart(2, '0');
  const ss = String(d.getSeconds()).padStart(2, '0');
  return `${yyyy}-${mm}-${dd} ${hh}:${mi}:${ss}`;
}

export function fmtLocalShortTime(tsMs) {
  return fmtLocalTime(tsMs, '');
}

export function fmtLocalMonthDayTime(tsMs) {
  return fmtLocalTime(tsMs, '');
}

export function fmtCompactDuration(ms) {
  const safeMs = Math.max(0, Number(ms || 0));
  if (safeMs >= 86_400_000) {
    return `${Math.max(1, Math.round(safeMs / 86_400_000))}d`;
  }
  if (safeMs >= 3_600_000) {
    return `${Math.max(1, Math.round(safeMs / 3_600_000))}h`;
  }
  return `${Math.max(1, Math.round(safeMs / 60_000))}m`;
}

export function formatCooldownRemaining(secRaw) {
  const sec = Math.max(0, Math.floor(Number(secRaw ?? 0)));
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

export const fmtUtcTime = fmtLocalTime;

export function computeOpenEntryNotional(hItem) {
  const entryPx = toFiniteNumber(hItem?.entry_price);
  const qty = toFiniteNumber(hItem?.quantity ?? hItem?.filled_quantity);
  if (entryPx !== null && qty !== null && entryPx > 0 && Math.abs(qty) > 0) {
    const prod = entryPx * Math.abs(qty);
    if (Number.isFinite(prod) && prod > 0) return prod;
  }
  const committed = toFiniteNumber(hItem?.committed_notional_usdc);
  return committed !== null && committed > 0 ? committed : null;
}

export function computeOpenPnlPct(hItem) {
  const pnl = toFiniteNumber(hItem?.unrealized_pnl_usdc);
  const notional = computeOpenEntryNotional(hItem);

  const backendPct = toFiniteNumber(hItem?.unrealized_pnl_pct);
  if (backendPct !== null) {
    if (backendPct === 0 && pnl !== null && Math.abs(pnl) > 0.005 && !(notional > 0)) {
      return null;
    }
    return backendPct;
  }
  if (pnl === null || !(notional > 0)) return null;
  const pct = (pnl / notional) * 100.0;
  return Number.isFinite(pct) ? pct : null;
}

export function computeOpenNetPnlUsdc(hItem) {
  const gross = toFiniteNumber(hItem?.unrealized_pnl_usdc);
  if (gross === null) return null;
  const fees = Math.max(0, toFiniteNumber(hItem?.fees_paid_usdc) ?? 0);
  const funding = toFiniteNumber(hItem?.funding_accrued_usdc) ?? 0;
  const net = gross - fees + funding;
  return Number.isFinite(net) ? net : null;
}

export function computeClosedEntryNotional(p) {
  const entryPx = toFiniteNumber(p?.entry_price);
  const qty = toFiniteNumber(p?.filled_quantity ?? p?.quantity ?? p?.requested_quantity);
  if (entryPx !== null && qty !== null && entryPx > 0 && Math.abs(qty) > 0) {
    const prod = entryPx * Math.abs(qty);
    if (Number.isFinite(prod) && prod > 0) return prod;
  }
  const serverNotional = toFiniteNumber(p?.entry_notional_usdc);
  if (serverNotional !== null && serverNotional > 0) return serverNotional;
  const committed = toFiniteNumber(p?.committed_notional_usdc);
  if (committed !== null && committed > 0) return committed;
  return null;
}

export function computeClosedPnlPct(p) {
  const pnl = toFiniteNumber(p?.realized_pnl_usdc);
  const notional = computeClosedEntryNotional(p);

  const backendPct = toFiniteNumber(p?.realized_pnl_pct);
  if (backendPct !== null) {
    if (backendPct === 0 && pnl !== null && Math.abs(pnl) > 0.005 && !(notional > 0)) {
      return null;
    }
    return backendPct;
  }
  if (pnl === null || !(notional > 0)) return null;
  const pct = (pnl / notional) * 100.0;
  return Number.isFinite(pct) ? pct : null;
}

export function computeVaultPnlPct(v, pctKey, pnlKey) {
  const eq = toFiniteNumber(v?.equity_usdc);
  const pnl = toFiniteNumber(v?.[pnlKey]);
  const basis = eq !== null && pnl !== null ? eq - pnl : null;

  const backendPct = toFiniteNumber(v?.[pctKey]);
  if (backendPct !== null) {
    if (backendPct === 0 && pnl !== null && Math.abs(pnl) > 0.005 && !(basis > 1e-6)) {
      return null;
    }
    return backendPct;
  }
  if (pnl === null || !(basis > 1e-6)) return null;
  const pct = (pnl / basis) * 100.0;
  return Number.isFinite(pct) ? pct : null;
}

/** R14-H1: Fall back to immutable created_at_ms when opened_at_ms is null (never updated_at_ms). */
export function isPreCapHolding(heldItem, capEpochMs) {
  if (!(capEpochMs > 0)) return false;
  const rawTs = heldItem?.opened_at_ms ?? heldItem?.created_at_ms;
  if (rawTs === null || rawTs === undefined) return false;
  const tsMs = Number(rawTs);
  return Number.isFinite(tsMs) && tsMs > 0 && tsMs < capEpochMs;
}

export function getConfigFloatFromDash(dash, key, fallback) {
  const row = (dash?.system_config || []).find((r) => r.config_key === key);
  if (!row) return fallback;
  const n = toFiniteNumber(row.config_value);
  return n !== null ? n : fallback;
}

export function getConfigNonNegFloatFromDash(dash, key, fallback = 0) {
  const row = (dash?.system_config || []).find((r) => r.config_key === key);
  if (!row) return fallback;
  const n = toFiniteNumber(row.config_value);
  return n !== null && n >= 0 ? n : fallback;
}

export function getConfigValueFromDash(dash, key, fallback = '') {
  const row = (dash?.system_config || []).find((r) => r.config_key === key);
  if (!row || row.config_value === null || row.config_value === undefined) {
    return fallback;
  }
  return String(row.config_value);
}

/**
 * Unified CSP-safe DOM element builder (strictly sets textContent/properties/attributes,
 * never raw markup or inline styles).
 */
export function h(tag, props = null, ...children) {
  const el = document.createElement(tag);
  if (props && typeof props === 'object') {
    for (const [k, v] of Object.entries(props)) {
      if (v === null || v === undefined || v === false) continue;
      if (k === 'className') {
        el.className = String(v);
      } else if (k === 'text') {
        el.textContent = String(v);
      } else if (k === 'dataset' && typeof v === 'object') {
        for (const [dk, dv] of Object.entries(v)) {
          if (dv !== null && dv !== undefined) {
            el.dataset[dk] = String(dv);
          }
        }
      } else if (k === 'attrs' && typeof v === 'object') {
        for (const [ak, av] of Object.entries(v)) {
          if (av !== null && av !== undefined && av !== false) {
            el.setAttribute(ak, av === true ? '' : String(av));
          }
        }
      } else if (
        k === 'id' ||
        k === 'type' ||
        k === 'title' ||
        k === 'colSpan' ||
        k === 'value' ||
        k === 'placeholder' ||
        k === 'disabled' ||
        k === 'selected' ||
        k === 'hidden'
      ) {
        el[k] = v;
      }
    }
  }
  for (const child of children) {
    if (child === null || child === undefined || child === false) continue;
    if (Array.isArray(child)) {
      for (const nested of child) {
        if (nested !== null && nested !== undefined && nested !== false) {
          el.append(typeof nested === 'string' ? document.createTextNode(nested) : nested);
        }
      }
    } else if (typeof child === 'string' || typeof child === 'number') {
      el.append(document.createTextNode(String(child)));
    } else {
      el.append(child);
    }
  }
  return el;
}

export function populatePnlElement(el, pnlUsdc, pnlPct, extraClass = '') {
  const numPnl = toFiniteNumber(pnlUsdc);
  const tone = pnlCellToneClass(numPnl);
  el.className = extraClass ? `${extraClass} pnl-cell ${tone}` : `pnl-cell ${tone}`;
  const valSpan = document.createElement('span');
  valSpan.className = 'pnl-val';
  valSpan.textContent = numPnl !== null ? fmtSignedPnlUsd(numPnl) : '—';
  const pctStr = fmtPnlCellPct(numPnl, pnlPct);
  if (pctStr !== null && numPnl !== null) {
    const pctSpan = document.createElement('span');
    pctSpan.className = 'pnl-pct';
    pctSpan.textContent = `(${pctStr})`;
    el.replaceChildren(valSpan, document.createTextNode(' '), pctSpan);
  } else {
    el.replaceChildren(valSpan);
  }
}

function fmtUsdAndPctText(usdc, pct, pctSuffix = '') {
  const numUsd = toFiniteNumber(usdc);
  if (numUsd === null) return '—';
  const usdStr = fmtSignedPnlUsd(numUsd);
  const pctStr = fmtPnlCellPct(numUsd, pct);
  return pctStr !== null ? `${usdStr} (${pctStr}${pctSuffix})` : usdStr;
}

function fmtRoePctText(pnlUsdc, marginLocked) {
  const numPnl = toFiniteNumber(pnlUsdc);
  const numMargin = toFiniteNumber(marginLocked);
  if (numPnl === null || numMargin === null || !(numMargin > 0)) return '—';
  const roePct = (numPnl / numMargin) * 100.0;
  const pctStr = fmtPnlCellPct(numPnl, roePct);
  return pctStr !== null ? `${pctStr} ROE` : '—';
}

function normalizeCoinKey(raw) {
  const trimmed = String(raw || '').trim();
  if (!trimmed) return '';
  const head = trimmed.split(/[\/\-:]/)[0] || trimmed;
  return head.trim().toUpperCase();
}

function parsePositionLeverageMap(dash) {
  const raw = getConfigValueFromDash(dash, 'live_exchange_position_leverage_json', '');
  if (!raw || !raw.trim()) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {};
  } catch (_) {
    return {};
  }
}

function formatLeverageMultiplier(lev) {
  const rounded = Math.round(lev);
  if (Math.abs(lev - rounded) < 0.05) {
    return `${rounded}x`;
  }
  return `${lev.toFixed(1)}x`;
}

function resolvePositionLeverageAndMargin(
  dash,
  { assetId, symbol, coin, entryNotional, isOpen }
) {
  const coinKey = normalizeCoinKey(coin || symbol);
  if (!coinKey && (assetId === null || assetId === undefined)) return null;

  const leverageMap = parsePositionLeverageMap(dash);
  const synced = coinKey
    ? leverageMap[coinKey] ?? leverageMap[String(coin || '').trim().toUpperCase()]
    : null;
  if (synced && typeof synced === 'object') {
    const lev = toFiniteNumber(synced.leverage);
    if (lev !== null && lev >= 1) {
      const levType =
        String(synced.leverage_type || 'cross').toLowerCase() === 'isolated'
          ? 'isolated'
          : 'cross';
      const syncedMargin =
        isOpen && synced.open === true ? toFiniteNumber(synced.margin_used_usdc) : null;
      const marginLocked =
        syncedMargin !== null && syncedMargin > 0
          ? syncedMargin
          : entryNotional !== null && entryNotional > 0
          ? entryNotional / lev
          : null;
      if (marginLocked !== null && marginLocked > 0) {
        return {
          leverage: lev,
          leverageType: levType,
          marginLocked,
          isEstimated: false,
          badgeLabel: `${formatLeverageMultiplier(lev)} ${levType}`,
        };
      }
    }
  }

  const assets = Array.isArray(dash?.exchange_assets) ? dash.exchange_assets : [];
  const matchedAsset =
    (assetId !== null && assetId !== undefined
      ? assets.find((a) => Number(a?.id) === Number(assetId))
      : null) ||
    (coinKey ? assets.find((a) => normalizeCoinKey(a?.coin || a?.symbol) === coinKey) : null);
  const maxLev = toFiniteNumber(matchedAsset?.max_leverage);
  if (maxLev !== null && maxLev >= 1 && entryNotional !== null && entryNotional > 0) {
    return {
      leverage: maxLev,
      leverageType: 'max',
      marginLocked: entryNotional / maxLev,
      isEstimated: true,
      badgeLabel: `~${formatLeverageMultiplier(maxLev)} max`,
    };
  }

  return null;
}

export function buildClosedPnlBreakdown(p, dash) {
  const key = `closed:${String(
    p?.position_id ?? p?.client_order_id ?? p?._resolved_symbol ?? p?.symbol ?? '0'
  )}`;
  const symbol = String(
    p?._resolved_symbol || p?.symbol || (p?.coin ? `${p.coin}-USDC` : '—')
  );
  const side = String(p?.side || 'LONG').toUpperCase();
  const entryNotional = computeClosedEntryNotional(p);
  const qty = Math.abs(toFiniteNumber(p?.filled_quantity ?? p?.quantity) ?? 0);
  const exitPx = toFiniteNumber(p?.exit_price ?? p?.current_price);
  const exitNotional = exitPx !== null && exitPx > 0 && qty > 0 ? exitPx * qty : null;
  const netPnlUsdc = toFiniteNumber(p?.realized_pnl_usdc);
  const feesPaid = Math.max(0, toFiniteNumber(p?.fees_paid_usdc) ?? 0);
  const fundingAccrued = toFiniteNumber(p?.funding_accrued_usdc) ?? 0;
  const grossPnlUsdc =
    netPnlUsdc !== null ? netPnlUsdc + feesPaid - fundingAccrued : null;
  const netPnlPct = computeClosedPnlPct(p);
  const grossPnlPct =
    grossPnlUsdc !== null && entryNotional !== null && entryNotional > 0
      ? (grossPnlUsdc / entryNotional) * 100.0
      : null;

  const exactEntryFee = toFiniteNumber(p?.entry_fees_usdc);
  const exactExitFee = toFiniteNumber(p?.exit_fees_usdc);
  let entryFee = 0;
  let exitFee = 0;
  let feesAreEstimated = false;
  if (exactEntryFee !== null && exactExitFee !== null) {
    entryFee = Math.max(0, exactEntryFee);
    exitFee = Math.max(0, exactExitFee);
  } else if (feesPaid > 1e-8) {
    const makerBps = getConfigFloatFromDash(dash, 'live_exchange_maker_fee_bps', 1.5);
    const takerBps = getConfigNonNegFloatFromDash(dash, 'live_exchange_taker_fee_bps', 4.5);
    const entryEstRaw = (entryNotional ?? 0) * (makerBps / 10000.0);
    const exitEstRaw = (exitNotional ?? entryNotional ?? 0) * (takerBps / 10000.0);
    const denom = entryEstRaw + exitEstRaw;
    const entryShare = denom > 0 ? entryEstRaw / denom : 0.25;
    entryFee = feesPaid * entryShare;
    exitFee = Math.max(0, feesPaid - entryFee);
    feesAreEstimated = true;
  }

  const marginInfo = resolvePositionLeverageAndMargin(dash, {
    assetId: p?.asset_id,
    symbol,
    coin: p?.coin,
    entryNotional,
    isOpen: false,
  });

  const hlClosePnl = grossPnlUsdc !== null ? grossPnlUsdc - exitFee : null;
  const hlDiff =
    netPnlUsdc !== null && hlClosePnl !== null ? netPnlUsdc - hlClosePnl : null;
  const estSuffix = feesAreEstimated ? ' (est.)' : '';

  const rows = [
    {
      label: 'Entry Amount (Size)',
      valueText: entryNotional !== null && entryNotional > 0 ? fmtUsd(entryNotional, 2) : '—',
      toneClass: '',
    },
    {
      label: 'Exit Value (HL Trade Value)',
      valueText: exitNotional !== null && exitNotional > 0 ? fmtUsd(exitNotional, 2) : '—',
      toneClass: '',
    },
  ];
  if (marginInfo) {
    rows.push({
      label: `Margin Locked (${marginInfo.badgeLabel})`,
      valueText: fmtUsd(marginInfo.marginLocked, 2),
      toneClass: '',
    });
  }
  rows.push(
    {
      label: 'Gross Diff vs Entry',
      valueText: fmtUsdAndPctText(grossPnlUsdc, grossPnlPct),
      toneClass: pnlCellToneClass(grossPnlUsdc),
    },
    {
      label: `Entry Fee${estSuffix}`,
      valueText: Math.abs(entryFee) > 0.00005 ? fmtSignedPnlUsd(-entryFee) : '$0.00',
      toneClass: Math.abs(entryFee) > 0.00005 ? pnlCellToneClass(-entryFee) : 'pnl-flat',
    },
    {
      label: `Exit Fee${estSuffix} (HL Fee)`,
      valueText: exitFee > 0.00005 ? fmtSignedPnlUsd(-exitFee) : '$0.00',
      toneClass: exitFee > 0.00005 ? 'pnl-neg' : 'pnl-flat',
    },
    {
      label: 'Funding Accrued',
      valueText: fmtSignedPnlUsd(fundingAccrued),
      toneClass: pnlCellToneClass(fundingAccrued),
    },
    {
      label: 'Net Return (After Fees)',
      valueText: fmtUsdAndPctText(netPnlUsdc, netPnlPct, marginInfo ? ' size' : ''),
      toneClass: pnlCellToneClass(netPnlUsdc),
      isTotal: true,
    }
  );
  if (marginInfo) {
    rows.push({
      label: marginInfo.isEstimated
        ? `Net ROE (on ~${fmtUsd(marginInfo.marginLocked, 2)})`
        : `Net ROE (on ${fmtUsd(marginInfo.marginLocked, 2)})`,
      valueText: fmtRoePctText(netPnlUsdc, marginInfo.marginLocked),
      toneClass: pnlCellToneClass(netPnlUsdc),
      isRoe: true,
    });
  }

  const note = !marginInfo
    ? '% = Return ÷ Entry Amount (unleveraged). HL ROE% multiplies by coin leverage.'
    : marginInfo.isEstimated
    ? `Size % = Return ÷ Entry Amount · ROE % estimated using coin max leverage (${marginInfo.badgeLabel}).`
    : `Size % = Return ÷ Entry Amount · ROE % = Return ÷ Margin Locked (${marginInfo.badgeLabel}).`;

  return {
    key,
    symbol,
    side,
    categoryLabel: 'CLOSED TRADE PNL',
    netPnlUsdc,
    netPnlPct,
    grossPnlUsdc,
    grossPnlPct,
    rows,
    footerTitle: 'Hyperliquid Comparison',
    footerLines: [
      {
        label: `HL "Closed PNL" (Gross − Exit Fee${feesAreEstimated ? ' est.' : ''})`,
        valueText: fmtSignedPnlUsd(hlClosePnl),
        toneClass: pnlCellToneClass(hlClosePnl),
      },
      {
        label: 'Diff vs HL (Entry Fee & Funding)',
        valueText: fmtSignedPnlUsd(hlDiff),
        toneClass: pnlCellToneClass(hlDiff),
      },
    ],
    note,
  };
}

export function buildOpenPnlBreakdown(heldItem, dash) {
  const key = `open:${String(heldItem?.position_id ?? heldItem?.symbol ?? '0')}`;
  const symbol = String(
    heldItem?.symbol || (heldItem?.coin ? `${heldItem.coin}-USDC` : '—')
  );
  const side = String(heldItem?.side || 'LONG').toUpperCase();
  const entryNotional = computeOpenEntryNotional(heldItem);
  const qty = Math.abs(toFiniteNumber(heldItem?.quantity ?? heldItem?.filled_quantity) ?? 0);
  const markPx = toFiniteNumber(heldItem?.mark_price);
  const markNotional =
    markPx !== null && markPx > 0 && qty > 0
      ? markPx * qty
      : toFiniteNumber(heldItem?.committed_notional_usdc);
  const grossPnlUsdc = toFiniteNumber(heldItem?.unrealized_pnl_usdc);
  const grossPnlPct = computeOpenPnlPct(heldItem);
  const feesPaid = Math.max(0, toFiniteNumber(heldItem?.fees_paid_usdc) ?? 0);
  const fundingAccrued = toFiniteNumber(heldItem?.funding_accrued_usdc) ?? 0;
  const netPnlUsdc = computeOpenNetPnlUsdc(heldItem);
  const netPnlPct =
    netPnlUsdc !== null && entryNotional !== null && entryNotional > 0
      ? (netPnlUsdc / entryNotional) * 100.0
      : grossPnlPct;

  const takerBps = getConfigNonNegFloatFromDash(dash, 'live_exchange_taker_fee_bps', 4.5);
  const estExitFee =
    markNotional !== null && markNotional > 0 ? markNotional * (takerBps / 10000.0) : 0;
  const estCloseNet = netPnlUsdc !== null ? netPnlUsdc - estExitFee : null;
  const estClosePct =
    estCloseNet !== null && entryNotional !== null && entryNotional > 0
      ? (estCloseNet / entryNotional) * 100.0
      : null;

  const marginInfo = resolvePositionLeverageAndMargin(dash, {
    assetId: heldItem?.asset_id,
    symbol,
    coin: heldItem?.coin,
    entryNotional,
    isOpen: true,
  });

  const rows = [
    {
      label: 'Entry Amount (Size)',
      valueText: entryNotional !== null && entryNotional > 0 ? fmtUsd(entryNotional, 2) : '—',
      toneClass: '',
    },
    {
      label: 'Current Mark Value',
      valueText: markNotional !== null && markNotional > 0 ? fmtUsd(markNotional, 2) : '—',
      toneClass: '',
    },
  ];
  if (marginInfo) {
    rows.push({
      label: `Margin Locked (${marginInfo.badgeLabel})`,
      valueText: fmtUsd(marginInfo.marginLocked, 2),
      toneClass: '',
    });
  }
  rows.push(
    {
      label: 'Gross Diff vs Entry',
      valueText: fmtUsdAndPctText(grossPnlUsdc, grossPnlPct),
      toneClass: pnlCellToneClass(grossPnlUsdc),
    },
    {
      label: 'Entry Fees Paid',
      valueText: feesPaid > 0.00005 ? fmtSignedPnlUsd(-feesPaid) : '$0.00',
      toneClass: feesPaid > 0.00005 ? 'pnl-neg' : 'pnl-flat',
    },
    {
      label: 'Funding Accrued',
      valueText: fmtSignedPnlUsd(fundingAccrued),
      toneClass: pnlCellToneClass(fundingAccrued),
    },
    {
      label: 'Net Return (Accrued)',
      valueText: fmtUsdAndPctText(netPnlUsdc, netPnlPct, marginInfo ? ' size' : ''),
      toneClass: pnlCellToneClass(netPnlUsdc),
      isTotal: true,
    }
  );
  if (marginInfo) {
    rows.push({
      label: marginInfo.isEstimated
        ? `Net ROE (on ~${fmtUsd(marginInfo.marginLocked, 2)})`
        : `Net ROE (on ${fmtUsd(marginInfo.marginLocked, 2)})`,
      valueText: fmtRoePctText(netPnlUsdc, marginInfo.marginLocked),
      toneClass: pnlCellToneClass(netPnlUsdc),
      isRoe: true,
    });
  }

  const hlUpnlLine = marginInfo
    ? {
        label: 'HL Positions "uPnL" (Gross / ROE)',
        valueText:
          grossPnlUsdc !== null
            ? `${fmtSignedPnlUsd(grossPnlUsdc)} (${fmtRoePctText(
                grossPnlUsdc,
                marginInfo.marginLocked
              )})`
            : '—',
        toneClass: pnlCellToneClass(grossPnlUsdc),
      }
    : {
        label: 'HL Positions "uPnL" (Gross)',
        valueText: fmtSignedPnlUsd(grossPnlUsdc),
        toneClass: pnlCellToneClass(grossPnlUsdc),
      };

  const note = !marginInfo
    ? '% = Return ÷ Entry Amount (unleveraged). HL ROE% multiplies by coin leverage.'
    : marginInfo.isEstimated
    ? `Size % = Return ÷ Entry Amount · ROE % estimated using coin max leverage (${marginInfo.badgeLabel}) until exchange leverage syncs.`
    : `Size % = Return ÷ Entry Amount · ROE % = Return ÷ Margin Locked (${marginInfo.badgeLabel}).`;

  return {
    key,
    symbol,
    side,
    categoryLabel: 'OPEN HOLDING PNL',
    netPnlUsdc,
    netPnlPct,
    grossPnlUsdc,
    grossPnlPct,
    rows,
    footerTitle: 'Hyperliquid Comparison',
    footerLines: [
      hlUpnlLine,
      {
        label: `Est. Net If Market Closed (-${takerBps.toFixed(1)} bps)`,
        valueText: fmtUsdAndPctText(estCloseNet, estClosePct),
        toneClass: pnlCellToneClass(estCloseNet),
      },
    ],
    note,
  };
}

export function buildVaultPnlBreakdown(v, mode = 'cur') {
  const isAllTime = mode === 'all';
  const addrOrName = String(v?.vault_address || v?.name || 'vault');
  const key = `vault:${addrOrName}:${isAllTime ? 'all' : 'cur'}`;
  const symbol = String(v?.name || 'Hyperliquid Vault');
  const netPnlUsdc = toFiniteNumber(isAllTime ? v?.all_time_pnl_usdc : v?.pnl_usdc);
  const netPnlPct = computeVaultPnlPct(
    v,
    isAllTime ? 'all_time_pnl_pct' : 'pnl_pct',
    isAllTime ? 'all_time_pnl_usdc' : 'pnl_usdc'
  );
  const equity = toFiniteNumber(v?.equity_usdc);
  const costBasis =
    equity !== null && netPnlUsdc !== null ? Math.max(0, equity - netPnlUsdc) : null;
  const commPct = Math.max(0, toFiniteNumber(v?.leader_commission_pct) ?? 0);
  let grossPnlUsdc = netPnlUsdc;
  let leaderShare = 0;
  if (netPnlUsdc !== null && netPnlUsdc > 0 && commPct > 0 && commPct < 100) {
    grossPnlUsdc = netPnlUsdc / (1.0 - commPct / 100.0);
    leaderShare = Math.max(0, grossPnlUsdc - netPnlUsdc);
  }
  const grossPnlPct =
    grossPnlUsdc !== null && costBasis !== null && costBasis > 1e-6
      ? (grossPnlUsdc / costBasis) * 100.0
      : netPnlPct;

  return {
    key,
    symbol,
    side: 'VAULT',
    categoryLabel: isAllTime ? 'VAULT ALL-TIME PNL' : 'VAULT POSITION PNL',
    netPnlUsdc,
    netPnlPct,
    grossPnlUsdc,
    grossPnlPct,
    rows: [
      {
        label: 'Implied Cost Basis',
        valueText: costBasis !== null ? fmtUsd(costBasis, 2) : '—',
        toneClass: '',
      },
      {
        label: 'Current Vault Equity',
        valueText: equity !== null ? fmtUsd(equity, 2) : '—',
        toneClass: '',
      },
      {
        label: 'Gross Gain (Before Fee)',
        valueText: fmtUsdAndPctText(grossPnlUsdc, grossPnlPct),
        toneClass: pnlCellToneClass(grossPnlUsdc),
      },
      {
        label: `Leader Profit Share (${commPct.toFixed(1)}%)`,
        valueText: leaderShare > 0.00005 ? fmtSignedPnlUsd(-leaderShare) : '$0.00',
        toneClass: leaderShare > 0.00005 ? 'pnl-neg' : 'pnl-flat',
      },
      {
        label: isAllTime ? 'Net All-Time Return' : 'Net Vault Return',
        valueText: fmtUsdAndPctText(netPnlUsdc, netPnlPct),
        toneClass: pnlCellToneClass(netPnlUsdc),
        isTotal: true,
      },
    ],
    footerTitle: 'Hyperliquid Vault Accounting',
    footerLines: [
      {
        label: `HL Vault PnL (Net of ${commPct.toFixed(1)}% Leader Fee)`,
        valueText: fmtSignedPnlUsd(netPnlUsdc),
        toneClass: pnlCellToneClass(netPnlUsdc),
      },
    ],
    note: '% = Net Return ÷ Implied Cost Basis (1x deposited equity — ROE equals Return %).',
  };
}

export function populateInteractivePnlCell(tdEl, spec, registryMap, activeKey = null) {
  if (registryMap && spec?.key) {
    registryMap.set(spec.key, spec);
  }
  const tone = pnlCellToneClass(spec?.netPnlUsdc);
  const isActive = Boolean(activeKey && spec?.key && activeKey === spec.key);
  tdEl.className = `pnl-cell pnl-interactive-cell ${tone}`;

  const netValText = spec?.netPnlUsdc !== null ? fmtSignedPnlUsd(spec.netPnlUsdc) : '—';
  const netPctText = fmtPnlCellPct(spec?.netPnlUsdc, spec?.netPnlPct);
  const primaryNodes = [
    h('span', { className: 'pnl-kind-tag', text: 'NET' }),
    h('span', { className: 'pnl-val', text: netValText }),
  ];
  if (netPctText !== null && spec?.netPnlUsdc !== null) {
    primaryNodes.push(h('span', { className: 'pnl-pct', text: `(${netPctText})` }));
  }
  primaryNodes.push(
    h('span', {
      className: 'pnl-info-badge',
      text: 'ⓘ',
      attrs: { 'aria-hidden': 'true' },
    })
  );

  const grossValText = spec?.grossPnlUsdc !== null ? fmtSignedPnlUsd(spec.grossPnlUsdc) : '—';
  const grossPctText = fmtPnlCellPct(spec?.grossPnlUsdc, spec?.grossPnlPct);
  const grossDisplay =
    grossPctText !== null && spec?.grossPnlUsdc !== null
      ? `${grossValText} (${grossPctText})`
      : grossValText;

  const grossTone = pnlCellToneClass(spec?.grossPnlUsdc);
  const netLabel = netPctText !== null ? `${netValText} (${netPctText})` : netValText;
  const triggerBtn = h(
    'button',
    {
      type: 'button',
      className: isActive ? 'pnl-hover-trigger is-pnl-anchor' : 'pnl-hover-trigger',
      dataset: { pnlKey: spec.key },
      attrs: {
        'aria-expanded': isActive ? 'true' : 'false',
        'aria-describedby': 'pnl-breakdown-popover',
        'aria-label': `${spec.symbol} ${spec.categoryLabel}: Net ${netLabel}, Gross ${grossDisplay}. Hover or activate for fee breakdown.`,
      },
    },
    h('span', { className: 'pnl-line-primary' }, ...primaryNodes),
    h(
      'span',
      { className: 'pnl-sub pnl-line-gross' },
      h('span', { className: 'pnl-kind-tag-sub', text: 'GROSS' }),
      h('span', { className: `pnl-gross-val ${grossTone}`, text: grossDisplay })
    )
  );

  tdEl.replaceChildren(triggerBtn);
}

export function renderPnlBreakdownPopoverContent(popoverEl, spec) {
  if (!popoverEl || !spec) return;
  const sideUpper = String(spec.side || '').toUpperCase();
  const sideClass =
    sideUpper === 'SHORT'
      ? 'side-pill short'
      : sideUpper === 'LONG'
      ? 'side-pill long'
      : 'pnl-pop-side-vault';

  const headerEl = h(
    'div',
    { className: 'pnl-pop-header' },
    h(
      'div',
      { className: 'pnl-pop-title-group' },
      h('span', { className: 'sym-badge', text: spec.symbol }),
      h('span', { className: sideClass, text: sideUpper })
    ),
    h('span', { className: 'pnl-pop-cat', text: spec.categoryLabel })
  );

  const rowEls = (spec.rows || []).map((r) => {
    const rowClass = r.isTotal
      ? 'pnl-pop-row is-total'
      : r.isRoe
      ? 'pnl-pop-row is-roe'
      : 'pnl-pop-row';
    return h(
      'div',
      { className: rowClass },
      h('span', { className: 'pnl-pop-label', text: r.label }),
      h('span', {
        className: r.toneClass ? `pnl-pop-val ${r.toneClass}` : 'pnl-pop-val',
        text: r.valueText,
      })
    );
  });

  const footerRowEls = (spec.footerLines || []).map((f) =>
    h(
      'div',
      { className: 'pnl-pop-row is-footer' },
      h('span', { className: 'pnl-pop-label', text: f.label }),
      h('span', {
        className: f.toneClass ? `pnl-pop-val ${f.toneClass}` : 'pnl-pop-val',
        text: f.valueText,
      })
    )
  );

  const footerEl = h(
    'div',
    { className: 'pnl-pop-footer' },
    h('div', { className: 'pnl-pop-footer-title', text: spec.footerTitle }),
    ...footerRowEls,
    h('div', { className: 'pnl-pop-note', text: spec.note })
  );

  popoverEl.replaceChildren(headerEl, h('div', { className: 'pnl-pop-rows' }, ...rowEls), footerEl);
}

export function createAddressChip(rawAddress) {
  const full = String(rawAddress || '').trim();
  const code = document.createElement('code');
  code.className = 'addr-chip';
  if (!full) {
    code.textContent = '—';
    return code;
  }
  code.title = full;
  if (full.length <= 10) {
    code.textContent = full;
    return code;
  }
  const head = document.createElement('span');
  head.className = 'addr-head';
  head.textContent = full.slice(0, -4);
  const tail = document.createTextNode(full.slice(-4));
  code.append(head, tail);
  return code;
}

export function createTableSmall(cls, text) {
  return h('small', { className: cls, text });
}

export function createSleeveTag(cls, title, text) {
  return h('span', { className: `sp-tag ${cls}`, title, text });
}

export function createStatusPillEl(cls, text) {
  return h('span', { className: `status-pill ${cls}`, text });
}

export function createEmptyRow(colSpan, text, cellClass = 'table-empty-cell') {
  return h(
    'tr',
    { dataset: { emptyRow: 'true' } },
    h('td', { colSpan, className: cellClass, text })
  );
}

export function createWalletStripItem(label, valText, valClass = 'kpi-wallet-val') {
  return h(
    'span',
    { className: 'kpi-wallet-item' },
    h('span', { className: 'kpi-wallet-label', text: label }),
    h('span', { className: valClass, text: valText })
  );
}

export function parseSortValue(raw, type) {
  if (raw === null || raw === undefined || raw === '') return null;
  if (type === 'number' || type === 'date') {
    const n = Number(raw);
    return Number.isFinite(n) ? n : null;
  }
  const s = String(raw).trim();
  return s.length > 0 && s !== '—' ? s : null;
}

export function compareSortValues(rawA, rawB, type, dir) {
  const a = parseSortValue(rawA, type);
  const b = parseSortValue(rawB, type);
  const aMissing = a === null;
  const bMissing = b === null;
  if (aMissing && bMissing) return 0;
  if (aMissing) return 1;
  if (bMissing) return -1;

  const factor = dir === 'ascending' ? 1 : -1;
  if (type === 'number' || type === 'date') {
    if (a === b) return 0;
    return factor * (a < b ? -1 : 1);
  }
  return factor * SORT_COLLATOR.compare(a, b);
}
