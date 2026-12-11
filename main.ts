// V1: Hot-launch sniper with a take-profit ladder, for the pump.fun 6h paper sprint.
//
// Buy a fresh curve inside its first 3 slots, at least 10 distinct early
// buyers, creator not sold, real SOL at least 10, stake 0.1 SOL capped under
// the 1% reserve cap. Exit on a ladder: sell half at +10%, the rest at +20%.
// Stop 3% with a break-even floor once up 10%, max hold 120 slots, exit on
// creator sell, cooldown after exit, late-window guardrail probes only if
// fills or coins lag pace.
//
// Deterministic by construction: no clock, no randomness, no I/O. Every
// decision is a pure function of the batches the harness sends, and iteration
// is only over insertion-ordered maps fed by the batch stream.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, Bot, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

const LAMPORTS = 1e9;
const CURVE_FEE = 0.0125;
const TX_FEE_SOL = 105_000 / LAMPORTS;

interface EarlyTrade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
}

interface CurveBook {
  created: number | null;
  creator: string | null;
  creatorSold: boolean;
  trades: EarlyTrade[];
  entered: boolean;
  lastExitSlot: number;
}

interface OpenTrade {
  openedSlot: number;
  entryPrice: number;
  costSol: number;
  peakValueSol: number;
  breakEvenArmed: boolean;
  ladderDone: boolean;
}

// ---- V1 settings (take-profit ladder version) ----
const MAX_ENTRY_AGE = 3; // decision slots after the CreateEvent
const MIN_BUYERS = 10; // distinct wallets buying in the first 3 slots
const MIN_REAL_SOL = 10; // real SOL reserve at the entry decision
const STAKE_SOL = 0.1; // fixed stake per position
const SIZE_CAP_BUFFER = 0.009; // stay under the 1% of real reserve cap
const BUY_SLIP_BPS = 1500;
const SELL_SLIP_BPS = 10_000;
const STOP_LOSS = 0.03; // gross stop vs cost
const TP_FIRST = 0.1; // ladder rung 1: sell half at +10%
const TP_REST = 0.2; // ladder rung 2: sell the rest at +20%
const BREAK_EVEN_AT = 0.1; // arm the break-even floor once up 10%
const BREAK_EVEN_FLOOR = 0.028; // floor covers round-trip fees (2.5% curve + tx)
const MAX_HOLD_SLOTS = 120;
const COOLDOWN_SLOTS = 150;
const MAX_MAIN = 5; // max momentum positions open at once
const TARGET_COINS = 25;
const TARGET_FILLS = 60;
const PACE_SECS = 14_400;
const PROBE_SOL = 0.011; // cheapest round trip that still clears 0.01 SOL after fees
const PROBE_MIN_REAL_SOL = 1.1;
const MAX_PROBES = 1;

const books = new Map<Pubkey, CurveBook>();
const open = new Map<Pubkey, OpenTrade>();
const probes = new Map<Pubkey, boolean>(); // false = buying, true = selling
let myFills = 0;
const myCoins = new Set<Pubkey>();
let firstBlockTime: number | null = null;
let lastBlockTime: number | null = null;

function bookOf(mint: Pubkey): CurveBook {
  let b = books.get(mint);
  if (b === undefined) {
    b = { created: null, creator: null, creatorSold: false, trades: [], entered: false, lastExitSlot: -1e12 };
    books.set(mint, b);
  }
  return b;
}

/** Current liquidation value of a held position in SOL, curve and tx fees deducted. */
function positionValue(state: BotState, mint: Pubkey, tokens: bigint): number {
  const curve = state.curves.get(mint);
  if (curve === undefined) return 0;
  const vq = Number(curve.virtual_quote_reserves);
  const vt = Number(curve.virtual_token_reserves);
  const t = Number(tokens);
  if (vt + t <= 0) return 0;
  return ((t * vq) / (vt + t) / LAMPORTS) * (1 - CURVE_FEE) - TX_FEE_SOL;
}

const bot: Bot = {
  onHello(_state: BotState) {
    // hello received: caps, seed and fees are read from state.hello inside onBatch.
  },

  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    const orders: OrderInput[] = [];
    const cap = state.hello.caps.max_orders_per_batch;
    const tx = TX_FEE_SOL;

    for (const f of batch.fills) {
      if (f.status === 'filled' && !f.client_id.startsWith('_')) {
        myFills++;
        myCoins.add(f.mint);
      }
    }

    const traded = new Set<Pubkey>();
    for (const e of batch.events) {
      if (e.block_time !== null) {
        if (firstBlockTime === null) firstBlockTime = e.block_time;
        if (lastBlockTime === null || e.block_time > lastBlockTime) lastBlockTime = e.block_time;
      }
      if (e.event === 'CreateEvent') {
        const b = bookOf(e.mint);
        b.created = e.slot;
        b.creator = e.creator;
      } else if (e.event === 'TradeEvent') {
        const b = bookOf(e.mint);
        const sol = Number(e.sol_amount) / LAMPORTS;
        b.trades.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user });
        if (!e.is_buy && b.creator !== null && e.user === b.creator) b.creatorSold = true;
        traded.add(e.mint);
      }
    }
    // Keep only the early window of each tape; old trades are never needed again.
    for (const mint of traded) {
      const b = books.get(mint)!;
      if (b.created !== null) {
        let cut = 0;
        while (cut < b.trades.length && b.trades[cut]!.slot <= b.created + MAX_ENTRY_AGE) cut++;
        // Drop trades older than the entry window once the curve is past it.
        if (now - b.created > MAX_ENTRY_AGE && cut > 0) b.trades.splice(0, cut);
      }
    }

    const pendingByMint = new Map<Pubkey, number>();
    for (const po of state.pending.values()) {
      pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);
    }

    // ---- Exits first: ladder rung, stops, take-profit, break-even floor, hold limit, creator sell.
    for (const [mint, t] of open) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) {
          open.delete(mint);
          bookOf(mint).lastExitSlot = now;
        }
        continue;
      }
      if (curve === undefined || curve.complete) continue;
      const value = positionValue(state, mint, pos.token_amount);
      const cost = Number(pos.cost_lamports) / LAMPORTS;
      if (value > t.peakValueSol) t.peakValueSol = value;
      if (value >= cost * (1 + BREAK_EVEN_AT)) t.breakEvenArmed = true;

      const held = now - t.openedSlot;
      let sellAll = false;
      let sellHalf = false;
      if (value < cost * (1 - STOP_LOSS)) sellAll = true;
      else if (t.breakEvenArmed && value < cost * (1 + BREAK_EVEN_FLOOR)) sellAll = true;
      else if (bookOf(mint).creatorSold) sellAll = true;
      else if (!t.ladderDone && value >= cost * (1 + TP_FIRST)) sellHalf = true;
      else if (held > MAX_HOLD_SLOTS && value < cost * (1 + TP_FIRST)) sellAll = true;
      else if (value >= cost * (1 + TP_REST)) sellAll = true;

      if (!sellAll && !sellHalf) continue;
      if (pendingByMint.has(mint)) {
        let sellPending = false;
        for (const po of state.pending.values()) {
          if (po.order.mint === mint && po.order.side === 'sell') sellPending = true;
        }
        if (sellPending) continue;
      }
      if (orders.length >= cap) break;
      if (sellHalf) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount / 2n, max_slippage_bps: SELL_SLIP_BPS });
        t.ladderDone = true;
      } else {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIP_BPS });
      }
    }

    // ---- Probe round trips: sell the probe as soon as its buy has landed.
    for (const [mint, selling] of probes) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) probes.delete(mint);
        continue;
      }
      if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
      if (orders.length >= cap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIP_BPS });
      if (!selling) probes.set(mint, true);
    }

    // ---- Entries: hot-launch sniper.
    let free = Number(state.freeCashLamports()) / LAMPORTS;
    let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
    let mainLeft = MAX_MAIN - open.size;
    for (const mint of traded) {
      if (orders.length >= cap) break;
      if (slotsLeft <= 0 || mainLeft <= 0) break;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (pendingByMint.has(mint) || probes.has(mint) || open.has(mint)) continue;
      const b = books.get(mint)!;
      if (b.created === null || b.entered) continue;
      if (now - b.lastExitSlot < COOLDOWN_SLOTS) continue;
      const age = now - b.created;
      if (age < 0 || age > MAX_ENTRY_AGE) continue;
      if (b.creatorSold) continue;
      const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
      if (rqSol < MIN_REAL_SOL) continue;
      // Distinct buyers inside the first 3 slots after creation.
      const buyers = new Set<string>();
      for (const tr of b.trades) {
        if (tr.buy && tr.slot <= b.created + MAX_ENTRY_AGE) buyers.add(tr.user);
      }
      if (buyers.size < MIN_BUYERS) continue;
      const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
      let amount = Math.min(capSol, STAKE_SOL, SIZE_CAP_BUFFER * rqSol);
      if (amount > free - tx) amount = free - tx;
      if (amount < 0.01) continue;
      const lamports = BigInt(Math.floor(amount * LAMPORTS));
      orders.push({ side: 'buy', mint, quote_lamports: lamports, max_slippage_bps: BUY_SLIP_BPS });
      free -= amount + tx;
      b.entered = true;
      slotsLeft--;
      mainLeft--;
      open.set(mint, {
        openedSlot: now,
        entryPrice: Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves),
        costSol: amount,
        peakValueSol: 0,
        breakEvenArmed: false,
        ladderDone: false,
      });
    }

    // ---- Guardrail pacing: late-window probes only.
    if (probes.size < MAX_PROBES && slotsLeft > 0 && firstBlockTime !== null && lastBlockTime !== null) {
      const pace = Math.min(1, (lastBlockTime - firstBlockTime) / PACE_SECS);
      const needCoins = myCoins.size < Math.ceil(TARGET_COINS * pace);
      const needFills = myFills < Math.ceil(TARGET_FILLS * pace);
      if ((needCoins || needFills) && pace > 0.5) {
        for (const mint of traded) {
          if (orders.length >= cap || probes.size >= MAX_PROBES) break;
          if (open.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
          if (needCoins && !needFills && myCoins.has(mint)) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          if (Number(curve.real_quote_reserves) / LAMPORTS < PROBE_MIN_REAL_SOL) continue;
          if (free < PROBE_SOL + 2 * tx) break;
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(PROBE_SOL * LAMPORTS)), max_slippage_bps: BUY_SLIP_BPS });
          probes.set(mint, false);
          free -= PROBE_SOL + tx;
        }
      }
    }

    return orders;
  },
};

await runBot(bot);
