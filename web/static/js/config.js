/* ============================================================================
   AEGIS QUANT v3.2.0 — SYSTEM CONFIGURATION VAULT & FORENSIC CATEGORY MAPPING
   ============================================================================ */

import {
  state,
  getEl,
  isImmutableConfigKey,
  computeFingerprint,
  isSectionDirty,
  invalidateSection,
  sortItemsForTable,
  attachRowSortData,
} from '/js/state.js';
import { toFiniteNumber, fmtLocalTime, h, createEmptyRow } from '/js/format.js';
import { saveConfigKeyValue } from '/js/api.js';
import { showToast } from '/js/modals.js';

const CONFIG_SORT_EXTRACTORS = {
  config_key: (c) => String(c?.config_key ?? ''),
  config_value: (c) => String(c?.config_value ?? ''),
  value_type: (c) => String(c?.value_type ?? ''),
  description: (c) => String(c?.description ?? ''),
  updated_at_ms: (c) => {
    const ts = toFiniteNumber(c?.updated_at_ms);
    return ts !== null && ts > 0 ? ts : null;
  },
};

const READONLY_TELEMETRY_CONFIG_KEYS = new Set([
  'live_exchange_maintenance_margin_usdc',
  'drawdown_high_watermark_usdc',
]);

function isReadOnlyConfigKey(key) {
  const lower = String(key || '').trim().toLowerCase();
  return isImmutableConfigKey(lower) || READONLY_TELEMETRY_CONFIG_KEYS.has(lower);
}

const PRIORITY_CONFIG_KEYS = [
  'profit_gate_signal_exits',
  'signal_exit_min_net_profit_pct',
  'core_min_open_interest_usdc',
  'max_entry_spread_bps',
  'max_single_asset_weight',
  'min_position_hold_sec',
  'max_alo_chase_ticks',
  'alo_chase_threshold_bps',
  'enable_twap_execution',
  'twap_min_notional_usdc',
  'twap_min_depth_fraction',
  'twap_duration_minutes',
  'twap_randomize',
  'enable_scale_order_entries',
  'walk_cost_impact_coeff_bps',
  'fee_tier',
  'maker_rebate_bps',
  'backtest_maker_volume_share_pct',
  'enable_funding_hold_cost_gate',
  'expected_directional_hold_hours',
  'funding_exit_timing_enabled',
  'funding_exit_defer_window_sec',
  's1_carry_mom_budget',
  's2_trend_breakout_budget',
  's3_event_reversion_budget',
  'enable_dynamic_sleeve_allocation',
  'dynamic_sleeve_lookback_days',
  'dynamic_sleeve_shrinkage',
  'enable_carry_sleeve',
  's4_carry_budget',
  'enable_hip3_xyz_tradfi',
  'tradfi_max_positions',
  'tradfi_signal_mode',
  'tradfi_min_open_interest_usdc',
  'carry_max_pairs',
  'carry_min_spread_bps',
  'carry_min_hold_edge_mult',
  'carry_spread_compress_exit_ratio',
  'carry_flip_exit_hours',
  'carry_sl_pct',
  'carry_pair_sl_pct',
  'carry_leg_emergency_sl_pct',
  'carry_unhedged_max_hold_hours',
  'carry_max_pair_beta_gap',
  'carry_min_oi_usdc',
  'carry_min_day_volume_usdc',
  'carry_max_hold_hours',
  'enable_chop_carry_rv',
  'chop_er_enter_threshold',
  'chop_coin_er24_max',
  'chop_carry_rv_budget',
  'chop_tp_pct',
  'chop_sl_pct',
  'beta_neutralization_mode',
  'max_portfolio_sigma_pct',
  'partial_tp_1r_enabled',
  'partial_tp_1r_trigger_r',
  'partial_tp_1r_fraction',
  'breakeven_trigger_max_pct',
  'chop_profit_lock_enabled',
  'chop_profit_lock_mfe_pct',
  'chop_profit_lock_pullback_ratio',
  'chop_profit_lock_min_floor_pct',
  'signal_first_catastrophe_stop_enabled',
  'catastrophe_stop_pct',
  'risk_capital_cap_usdc',
  'max_daily_drawdown_pct',
  'drawdown_tier1_pct',
  'drawdown_tier2_pct',
  'drawdown_high_watermark_usdc',
  'min_maintenance_margin_buffer_mult',
  'live_exchange_maintenance_margin_usdc',
  'min_equity_halt_usdc',
  'risk_per_trade_equity_pct',
  'live_exchange_equity_usdc',
  'risk_tier',
  'target_leverage_multiplier',
  'max_open_positions',
  'min_entry_interval_sec',
  'max_gross_leverage_x',
  'execution_mode',
  'trading_run_mode',
  'alert_instance_label',
  'alert_timezone_offset',
  'alert_silent_info',
  'alert_on_working_order',
  'alert_on_open_fill',
  'alert_on_partial_tp',
  'alert_on_position_close',
  'alert_on_risk_events',
  'alert_digest_enabled',
  'alert_digest_hours_local',
  'telegram_thread_id',
  'telegram_thread_trades',
  'telegram_thread_risk',
  'telegram_thread_digest',
  'discord_avatar_url',
];

export function classifyConfigKeyCategory(key) {
  const k = String(key || '').toLowerCase();
  if (
    k === 'hyperliquid_vault_address' ||
    k === 'hyperliquid_agent_address' ||
    k.startsWith('vault_') ||
    k === 'live_vault_info_json'
  ) {
    return 'wallet';
  }
  if (k.includes('alert') || k.includes('telegram') || k.includes('discord')) {
    return 'alerts';
  }
  if (
    k === 'enable_carry_sleeve' ||
    k === 'enable_hip3_xyz_tradfi' ||
    k.startsWith('hip3_') ||
    k.startsWith('tradfi_') ||
    k.startsWith('s1_') ||
    k.startsWith('s2_') ||
    k.startsWith('s3_') ||
    k.startsWith('s4_') ||
    k.startsWith('s5_') ||
    k.startsWith('carry_') ||
    k === 'enable_funding_forecast_model' ||
    k === 'enable_dynamic_sleeve_allocation' ||
    k.startsWith('dynamic_sleeve_') ||
    k === 'enable_chop_carry_rv' ||
    (k.startsWith('chop_') && !k.startsWith('chop_profit_lock_')) ||
    k === 'enable_breadth_regime_gate' ||
    k.startsWith('breadth_') ||
    k === 'short_bottom_guard_mode' ||
    k === 'solo_s1_max_weight' ||
    k === 'require_s2_confirm_longs_outside_bull' ||
    k === 'max_entry_24h_extension_pct' ||
    k === 'max_entry_ema24_atr_dev'
  ) {
    return 'sleeves';
  }
  if (k.startsWith('backtest_')) {
    return 'execution';
  }
  if (
    k === 'beta_neutralization_mode' ||
    k === 'enable_beta_neutralization' ||
    k === 'max_portfolio_sigma_pct' ||
    k.startsWith('partial_tp_1r_') ||
    k.startsWith('drawdown_') ||
    k === 'live_exchange_maintenance_margin_usdc' ||
    k === 'min_maintenance_margin_buffer_mult' ||
    k === 'max_open_positions' ||
    k === 'min_entry_interval_sec' ||
    k === 'min_position_hold_sec' ||
    k === 'profit_gate_signal_exits' ||
    k === 'signal_exit_min_net_profit_pct' ||
    k.startsWith('early_loser_') ||
    k === 'min_equity_halt_usdc' ||
    k === 'risk_per_trade_equity_pct' ||
    k.startsWith('take_profit_') ||
    k.startsWith('breakeven_') ||
    k.startsWith('profit_lock_') ||
    k.startsWith('chop_profit_lock_') ||
    k === 'signal_first_catastrophe_stop_enabled' ||
    k === 'catastrophe_stop_pct' ||
    k.startsWith('stagnation_') ||
    k.startsWith('hysteresis_') ||
    k.includes('risk_tier') ||
    k.includes('risk_capital') ||
    k.includes('leverage') ||
    k.includes('weight') ||
    k.includes('stop') ||
    k.includes('cooldown') ||
    k.includes('drawdown') ||
    k.includes('spread') ||
    k.includes('equity') ||
    k.includes('max_open')
  ) {
    return 'risk';
  }
  if (
    k.startsWith('trading_run_mode') ||
    k === 'enable_funding_hold_cost_gate' ||
    k === 'expected_directional_hold_hours' ||
    k.startsWith('funding_exit_') ||
    k.startsWith('funding_entry_') ||
    k.startsWith('enable_twap_') ||
    k.startsWith('twap_') ||
    k === 'enable_scale_order_entries' ||
    k === 'fee_tier' ||
    k === 'maker_rebate_bps' ||
    k === 'backtest_maker_volume_share_pct' ||
    k.startsWith('walk_cost_') ||
    k.startsWith('max_alo_') ||
    k.startsWith('alo_') ||
    k.startsWith('entry_ioc_') ||
    k.startsWith('sl_trigger_') ||
    k.startsWith('passive_close_') ||
    k.startsWith('emergency_ioc_') ||
    k.startsWith('trigger_oracle_') ||
    k.startsWith('min_entry_l2_') ||
    k.startsWith('max_entry_oracle_') ||
    k.startsWith('testnet_') ||
    k.startsWith('core_min_') ||
    k.startsWith('event_min_') ||
    k.startsWith('auto_deleverage_') ||
    k.startsWith('retention_') ||
    k.startsWith('hl_') ||
    k.startsWith('candle_') ||
    k.includes('entry_interval') ||
    k.includes('execution') ||
    k.includes('hyperliquid') ||
    k.includes('scanner') ||
    k.includes('priority') ||
    k.includes('chase') ||
    k.includes('fee') ||
    k.includes('notional') ||
    k.includes('volume')
  ) {
    return 'execution';
  }
  if (
    k.includes('wallet') ||
    k.includes('private_key') ||
    k.includes('agent') ||
    k.includes('vault') ||
    k.includes('master_key') ||
    k.includes('token')
  ) {
    return 'wallet';
  }
  return 'all';
}

export function setConfigCategory(cat) {
  state.configCategory = cat;
  document.querySelectorAll('.cfg-cat-btn[data-cat]').forEach((btn) => {
    btn.classList.toggle('active', btn.getAttribute('data-cat') === cat);
  });
  invalidateSection('config-tab');
  invalidateSection('config-modal');
  renderSystemConfigTables(true);
}

export function openConfigModal() {
  const modal = getEl('config-settings-modal');
  if (modal) {
    modal.classList.add('open');
    invalidateSection('config-modal');
    renderSystemConfigTables(true);
  }
}

export function closeConfigModal() {
  const modal = getEl('config-settings-modal');
  if (modal) {
    modal.classList.remove('open');
  }
}

export async function submitConfigUpdate() {
  const keyEl = getEl('cfg-key-input');
  const valEl = getEl('cfg-val-input');
  const key = keyEl ? keyEl.value.trim() : '';
  const val = valEl ? valEl.value.trim() : '';
  if (!key) {
    showToast('Please enter a config_key to update', true);
    return;
  }
  await saveConfigKeyValue(key, val);
  if (valEl) valEl.value = '';
}

export async function saveSingleConfigRow(key, inputId) {
  const el = document.getElementById(inputId);
  if (!el) return;
  const val = el.value.trim();
  if (el.getAttribute('data-is-secret') === 'true' && !val) {
    showToast(`Enter a new secret value before saving '${key}'`, true);
    return;
  }
  await saveConfigKeyValue(key, val);
}

function buildInlineConfigControlNode(row, idPrefix, rowIdx = 0) {
  const key = String(row.config_key || '');
  const val = String(row.config_value ?? '');
  const vtype = String(row.value_type || 'string').toLowerCase();
  const safeSlug = key.replace(/[^a-zA-Z0-9_-]/g, '_');
  const inputId = `${idPrefix}-cfg-input-${rowIdx}-${safeSlug}`;

  if (isReadOnlyConfigKey(key)) {
    return h('span', {
      className: 'pnl-flat',
      title: 'Immutable security policy or internal state key',
      text: 'Locked Policy',
    });
  }

  let enumOptions = null;
  if (key === 'execution_mode') {
    enumOptions = ['TESTNET', 'LIVE', 'PAPER'];
  } else if (key === 'trading_run_mode') {
    enumOptions = ['ACTIVE', 'DRAIN', 'PAUSED', 'HALTED', 'STANDBY'];
  } else if (key === 'risk_tier') {
    enumOptions = ['extreme', 'aggressive', 'standard', 'conservative', 'custom'];
  } else if (key === 'alert_provider') {
    enumOptions = ['telegram', 'discord', 'both'];
  } else if (key === 'vault_role') {
    enumOptions = ['follower', 'operator', 'none'];
  } else if (key === 'short_bottom_guard_mode') {
    enumOptions = ['disjunctive', 'bear_conjunctive', 'conjunctive'];
  } else if (key === 'beta_neutralization_mode') {
    enumOptions = ['subspace_projection', 'btc_hedge_leg', 'beta_tilt'];
  } else if (key === 'fee_tier') {
    enumOptions = ['wood', 'bronze', 'silver', 'gold', 'platinum', 'diamond', 'custom'];
  } else if (vtype === 'bool' || val === 'true' || val === 'false') {
    enumOptions = ['true', 'false'];
  }

  const saveBtn = h('button', {
    type: 'button',
    className: 'cfg-save-btn',
    text: 'Save',
    dataset: {
      action: 'save-config',
      key,
      inputId,
    },
  });

  if (enumOptions) {
    const sel = h('select', { id: inputId, className: 'cfg-inline-select' });
    for (const opt of enumOptions) {
      sel.appendChild(
        h('option', {
          value: opt,
          text: opt,
          selected: val.toLowerCase() === opt.toLowerCase(),
        })
      );
    }
    return h('div', { className: 'cfg-inline-controls' }, sel, saveBtn);
  }

  const isSecret =
    vtype === 'secret' ||
    val === '[FERNET_ENCRYPTED_SECRET]' ||
    val === '[UNSET]' ||
    key.includes('private_key') ||
    key.includes('token') ||
    key.includes('webhook');

  if (isSecret && key !== 'telegram_chat_id') {
    return h(
      'div',
      { className: 'cfg-inline-controls' },
      h('input', {
        type: 'password',
        id: inputId,
        className: 'cfg-inline-input',
        placeholder: 'Enter new secret to overwrite...',
        dataset: {
          isSecret: 'true',
          action: 'save-config-enter',
          key,
          inputId,
        },
      }),
      saveBtn
    );
  }

  const prefill = val === '[UNSET]' || val.includes('...') ? '' : val;
  const placeholder = val.includes('...') ? `${val} (enter full value)` : 'Enter value...';
  return h(
    'div',
    { className: 'cfg-inline-controls' },
    h('input', {
      type: 'text',
      id: inputId,
      className: 'cfg-inline-input',
      value: prefill,
      placeholder,
      dataset: {
        action: 'save-config-enter',
        key,
        inputId,
      },
    }),
    saveBtn
  );
}

function renderConfigRowsDom(tbody, rows, prefix) {
  if (rows.length === 0) {
    tbody.replaceChildren(
      createEmptyRow(6, 'No configuration keys matching filter.')
    );
    return;
  }
  const trList = rows.map((c, idx) =>
    h(
      'tr',
      null,
      h('td', null, h('strong', { className: 'cfg-key-name', text: String(c.config_key ?? '') })),
      h(
        'td',
        null,
        h('code', {
          className: 'cfg-val-code',
          title: String(c.config_value ?? ''),
          text: String(c.config_value ?? ''),
        })
      ),
      h('td', null, buildInlineConfigControlNode(c, prefix, idx)),
      h('td', null, h('span', { className: 'tab-count', text: String(c.value_type ?? '') })),
      h(
        'td',
        { className: 'cfg-desc-cell' },
        h('div', { className: 'cfg-desc-text', text: String(c.description ?? '') })
      ),
      h('td', { className: 'num-cell', text: fmtLocalTime(c.updated_at_ms) })
    )
  );
  tbody.replaceChildren(...trList);
}

export function renderSystemConfigTables(force = false) {
  const dash = state.dashboard;
  if (!dash) return;

  if (!force && document.activeElement) {
    const activeCls = document.activeElement.className || '';
    if (
      activeCls.includes('cfg-inline-input') ||
      activeCls.includes('cfg-inline-select')
    ) {
      return;
    }
  }

  const configs = dash.system_config || [];
  const cat = state.configCategory || 'all';
  const tabQuery = (getEl('scanner-search-input')?.value || '').trim().toUpperCase();
  const modalQuery = (getEl('modal-cfg-search')?.value || '').trim().toUpperCase();

  const filterRows = (q) =>
    configs
      .filter((c) => {
        const k = String(c.config_key || '').toLowerCase();
        const isDualRiskExec =
          k === 'max_open_positions' ||
          k === 'min_entry_interval_sec' ||
          k === 'core_min_open_interest_usdc';
        if (
          cat !== 'all' &&
          classifyConfigKeyCategory(c.config_key) !== cat &&
          !(isDualRiskExec && (cat === 'risk' || cat === 'execution'))
        ) {
          return false;
        }
        if (!q) return true;
        return (
          String(c.config_key || '').toUpperCase().includes(q) ||
          String(c.description || '').toUpperCase().includes(q)
        );
      })
      .sort((a, b) => {
        const ia = PRIORITY_CONFIG_KEYS.indexOf(String(a.config_key || ''));
        const ib = PRIORITY_CONFIG_KEYS.indexOf(String(b.config_key || ''));
        if (ia !== -1 && ib !== -1) return ia - ib;
        if (ia !== -1) return -1;
        if (ib !== -1) return 1;
        return String(a.config_key || '').localeCompare(String(b.config_key || ''));
      });

  const tbTab = getEl('tbody-system-config');
  if (tbTab && (force || state.activeTab === 'config')) {
    const tabSort = state.tableSort['table-system-config'];
    const fpTab = computeFingerprint([configs, cat, tabQuery, tabSort, dash.immutable_config_keys]);
    if (force || isSectionDirty('config-tab', fpTab)) {
      const tabRows = sortItemsForTable(
        filterRows(tabQuery),
        'table-system-config',
        CONFIG_SORT_EXTRACTORS
      );
      tbTab.dataset.truncated = 'false';
      renderConfigRowsDom(tbTab, tabRows, 'tab');
      attachRowSortData(tbTab, tabRows, CONFIG_SORT_EXTRACTORS);
    }
  }

  const modalEl = getEl('config-settings-modal');
  const tbModal = getEl('tbody-modal-system-config');
  if (tbModal && modalEl && modalEl.classList.contains('open')) {
    const modalSort = state.tableSort['table-modal-system-config'];
    const fpModal = computeFingerprint([configs, cat, modalQuery, modalSort, dash.immutable_config_keys]);
    if (force || isSectionDirty('config-modal', fpModal)) {
      const modalRows = sortItemsForTable(
        filterRows(modalQuery),
        'table-modal-system-config',
        CONFIG_SORT_EXTRACTORS
      );
      tbModal.dataset.truncated = 'false';
      renderConfigRowsDom(tbModal, modalRows, 'modal');
      attachRowSortData(tbModal, modalRows, CONFIG_SORT_EXTRACTORS);
    }
  }
}
