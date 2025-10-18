import { config as dotenvCfg } from 'dotenv';
import WebSocket from 'ws';
import { InfoType, SPOT_ASSET_INDEX_OFFSET, WSS_URLS } from './constants';
import type { AllMids, MetaAndAssetCtxs, ParsedPostResponse, SpotMetaAndAssetCtxs, WsOrder, WsPostResponse } from './types';
dotenvCfg();

type WsIncoming =
  | {
      channel: 'subscriptionResponse';
      data: unknown;
    }
  | {
      channel: 'allMids';
      data: AllMids;
    }
  | Record<string, unknown>;

export type Config = {
  wsUrl: string; // default mainnet
  walletsToTrackAndCopy: string[];
  reconnectMaxRetries: number;
};

type PerpRowPatch = {
  name: string; // perps_pair.name (e.g. "BTC")
  // numbers already parsed
  markPrice?: number;
  midPrice?: number | null;
  prevDayPx?: number;
  oraclePx?: number;
  dayNtlVlm?: number;
  dayBaseVlm?: number;
  funding?: string;
  premium?: string;
  openInterest?: string;
};

type SpotRowPatch = {
  name: string; // spot_pairs.name (e.g. "@123")
  markPrice?: number;
  midPrice?: number | null;
  dayNtlVlm?: number;
  dayBaseVlm?: number;
  prevDayPx?: number;
};

type TokenRowPatch = {
  index?: number; // tokens.index (preferred) — we’ll fill from cache via spotPairs
  tokenID?: string; // fallback upsert key if needed
  markPrice?: number;
  midPrice?: number | null;
  prevDayPrice?: number;
  dayNtlVlm?: number;
  dayBaseVlm?: number;
  circulatingSupply?: string;
  totalSupply?: string;
};

async function safeQuery<T>(fn: () => Promise<T>, retries = 5): Promise<T> {
  let lastErr;
  for (let i = 0; i < retries; i++) {
    try {
      return await fn();
    } catch (err: any) {
      if (err.code === 'ETIMEDOUT' || err.code === 'ECONNRESET' || err.code === 'ECONNREFUSED') {
        console.error(`[DB] Query failed (attempt ${i + 1} - SleepInterval ${2000 * 2 ** i}): ${err.message}`);
        lastErr = err;
        await new Promise((res) => setTimeout(res, 2000 * 2 ** i));
        continue;
      }
      throw err; // if not a network error
    }
  }
  throw lastErr;
}

class AssetNameToIdxCache {
  private static cache = new Map<string, { index: number; usdPrice: number }>();
  // Needed only for spot
  private static reverseCoinIdToNameMap = new Map<string, string>();

  async init(ws: HyperliquidWS) {
    if (AssetNameToIdxCache.cache.size !== 0) return;

    const newMap = AssetNameToIdxCache.cache;
    const revMap = AssetNameToIdxCache.reverseCoinIdToNameMap;
    const spot = await ws.getSpotCtx();

    const [{ universe, tokens }, ctxs] = spot;
    universe?.forEach((v) => {
      const baseToken = tokens[v.tokens[0]];
      const quoteToken = tokens[v.tokens[1]];
      const ctx = ctxs.find((c) => c.coin === v.name);
      const pairName = `${baseToken?.name}/${quoteToken?.name}`;
      if (pairName) {
        newMap.set(pairName, { index: SPOT_ASSET_INDEX_OFFSET + v.index, usdPrice: ctx?.midPx ? parseFloat(ctx.midPx) : 0 });
        revMap.set(v.name, pairName);
      }
    });

    const perps = await ws.getPerpsCtx();
    {
      const [{ universe }, ctxs] = perps;
      universe?.forEach((v, idx) => {
        const ctx = ctxs[idx];
        newMap.set(v.name, { index: idx, usdPrice: ctx?.midPx ? parseFloat(ctx.midPx) : 0 });
      });
    }
    console.log(`BTC: ${JSON.stringify(newMap.get('BTC'))} \nETH: ${JSON.stringify(newMap.get('ETH'))}`);
  }

  /**
   *
   * @param asset
   * BTC/ETH.. for perps
   *
   * UBTC/USDC, UETH/USDC... for spot
   * @returns
   */
  public static getSpotTokenPairName(asset: string) {
    return AssetNameToIdxCache.cache.get(asset);
  }

  public static getCoinIDToPairName(coinID: string) {
    return AssetNameToIdxCache.reverseCoinIdToNameMap.get(coinID);
  }
}

export class HyperliquidWS {
  private wsUrl: string | undefined = undefined;
  private ws: WebSocket | null = null;
  private lastRecvAt = 0;
  private hbTimer: NodeJS.Timeout | null = null;
  private reconnectAttempts = 0;
  private maxReconnects = 0;

  private indexCache = new AssetNameToIdxCache();

  private walletsCopying: string[] = [];

  private _reqCounter = 0;
  private _postResults = new Map<number, ParsedPostResponse>();

  constructor(cfg: Config) {
    this.wsUrl = cfg.wsUrl;
    this.maxReconnects = cfg.reconnectMaxRetries;
    this.walletsCopying = cfg.walletsToTrackAndCopy;
  }

  async start() {
    await this.open();
  }

  stop() {
    if (this.hbTimer) clearInterval(this.hbTimer);
    this.hbTimer = null;
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.close(1000, 'client stop');
    }
    this.ws = null;
  }

  // -------------------------------------------------------------------------------------------------------------------
  // Connection lifecycle
  // -------------------------------------------------------------------------------------------------------------------

  private async open() {
    this.ws = new WebSocket(this.wsUrl!);

    this.ws.on('open', () => this.onOpen());

    // message data can be Buffer | ArrayBuffer | Buffer[]
    this.ws.on('message', (data: Buffer | ArrayBuffer | Buffer[]) => {
      this.onMessage(Buffer.isBuffer(data) ? data.toString() : data.toString());
    });

    this.ws.on('error', (err: Error) => this.onError(err));

    // reason is a Buffer per ws typings
    this.ws.on('close', (code: number, reason: Buffer) => {
      this.onClose(code, reason.toString());
    });
  }

  private async onOpen() {
    this.reconnectAttempts = 0;
    this.lastRecvAt = Date.now();
    console.log(`connected to:${this.wsUrl}`);

    if (this.hbTimer) clearInterval(this.hbTimer);
    this.hbTimer = setInterval(() => this.ping(), 30_000);

    // Subscribe to streams
    await this.subscribeAll().catch((e) => console.error('[WS] subscribe error', e));
    await this.indexCache.init(this);
  }

  private onError(err: unknown) {
    console.error('[WS] error', err);
  }

  private onClose(code: number, reason: string) {
    console.warn('[WS] closed', code, reason);
    if (this.hbTimer) clearInterval(this.hbTimer);
    this.hbTimer = null;
    this.scheduleReconnect();
  }

  private scheduleReconnect() {
    if (this.maxReconnects >= 0 && this.reconnectAttempts >= this.maxReconnects) {
      console.error('[WS] max reconnect attempts reached; giving up');
      return;
    }
    const delay = Math.min(60 * 1000, 1000 * 2 ** this.reconnectAttempts);
    this.reconnectAttempts += 1;
    console.log(`[WS] reconnecting in ${delay}ms...`);
    setTimeout(() => this.open(), delay);
  }

  private async ping() {
    const now = Date.now();
    if (now - this.lastRecvAt > 45_000) {
      console.log('[WS] ping -> server (idle ms=', now - this.lastRecvAt, ')');
      await this.send({ method: 'ping' });
    }
    // Clear timedOut results if any
    for (const [k, v] of this._postResults.entries()) {
      if (v.ts > now + 60_000) this._postResults.delete(k);
    }
  }

  private async send(obj: unknown) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    await this._sendMessage(JSON.stringify(obj));
  }

  static sleep(ms: number) {
    return new Promise((r) => setTimeout(r, ms));
  }

  private async _sendMessage(obj: string) {
    return new Promise<1>((resolve, reject) => {
      this.ws!.send(obj, (err) => {
        if (err) reject(err);
        else resolve(1);
      });
    });
  }

  private async _getResult(id: number) {
    const ti = performance.now();
    while (true) {
      const potentialRes = this._postResults.get(id);
      if (potentialRes) return potentialRes;
      if (performance.now() - ti >= 30_000) throw new Error('Timed out after 30s');
      await HyperliquidWS.sleep(100);
    }
  }

  public async getSpotCtx() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) throw new Error(`[WS] not connected ${this.ws?.readyState}`);
    this._reqCounter++;
    const reqID = this._reqCounter;
    await this._sendMessage(
      JSON.stringify({
        method: 'post',
        id: reqID,
        request: {
          type: 'info',
          payload: { type: InfoType.SPOT_META_AND_ASSET_CTXS },
        },
      })
    );
    const result = (await this._getResult(reqID)).payload.data as SpotMetaAndAssetCtxs;
    return result;
  }

  public async getPerpsCtx() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) throw new Error(`[WS] not connected ${this.ws?.readyState}`);
    this._reqCounter++;
    const reqID = this._reqCounter;
    await this._sendMessage(
      JSON.stringify({
        method: 'post',
        id: reqID,
        request: {
          type: 'info',
          payload: { type: InfoType.PERPS_META_AND_ASSET_CTXS },
        },
      })
    );
    const result = (await this._getResult(reqID)).payload.data as MetaAndAssetCtxs;
    return result;
  }

  private async subscribeAll() {
    console.log('[WS] subscribing to wallets', this.walletsCopying);

    this.send({
      method: 'subscribe',
      subscription: { type: 'allMids' }, // dex optional: first perp dex includes spot mids
    });
    console.log('[WS] subscribe sent: allMids');

    for (const addr of this.walletsCopying) {
      await this.send({
        method: 'subscribe',
        subscription: { type: 'orderUpdates', user: addr }, // Perps
      });
    }
    console.log('[WS] subscribe sent: orderUpdates for', this.walletsCopying);
  }

  private async onMessage(raw: string) {
    this.lastRecvAt = Date.now();

    let msg: WsIncoming;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }

    if ((msg as any).channel === 'pong') {
      return;
    }

    try {
      switch (msg.channel) {
        case 'subscriptionResponse':
          return;

        case 'allMids':
          this.handleAllMidUpdate((msg.data as any).mids as Record<string, string>);
          return;
        case 'orderUpdates':
          this.handleUserWsOrder(msg.data as WsOrder[]);
          return;
        case 'post':
          const { data: postResponse } = msg as unknown as WsPostResponse;
          this._postResults.set(postResponse.id, {
            payload: postResponse.response.payload,
            ts: Date.now(),
          });
          return;
        default:
          console.log('Default case hit for msg:', msg.channel, msg.data);
          return;
      }
    } catch (e) {
      console.error('Unsupported message received:', e, msg);
    }
  }

  handleAllMidUpdate(mids: Record<string, string>) {
    for (const [k, v] of Object.entries(mids)) {
      let pairName = k;
      if (pairName.startsWith('@')) pairName = AssetNameToIdxCache.getCoinIDToPairName(k) ?? pairName;
      const objRef = AssetNameToIdxCache.getSpotTokenPairName(pairName);
      if (objRef) objRef.usdPrice = parseFloat(v);
    }
  }

  handleUserWsOrder(orderUpdates: WsOrder[]) {
    for (const order of orderUpdates) {
      console.log(order);
      if (order.status === 'open') {
      } else if (order.status.includes('cancel') || order.status.includes('rejected')) {
        // Just cancel

        break;
      }
    }
  }

  handleUserEvents(events: any) {
    console.log('USEREVENTS', events);
    console.log('USEREVENTS', events.openOrders);
  }
}

async function main() {
  const rt = new HyperliquidWS({
    wsUrl: process.env.ENV === 'mainnet' ? WSS_URLS.PRODUCTION : WSS_URLS.TESTNET,
    reconnectMaxRetries: 5,
    walletsToTrackAndCopy: ['0x4e53eEb23B2aF3628BA7C04484287d2f98AEF480'],
  });
  await rt.start();

  // graceful shutdown
  process.on('SIGINT', () => {
    console.log('SIGINT');
    rt.stop();
    process.exit(0);
  });
  process.on('SIGTERM', () => {
    console.log('SIGTERM');
    rt.stop();
    process.exit(0);
  });

  process.on('unhandledRejection', (reason, promise) => {
    let actualError: any = undefined;
    Object.getOwnPropertySymbols(reason).forEach((sym) => {
      if (sym.description === 'kError') {
        actualError = (reason as any)[sym];
      }
    });
    console.log('Actual error:', actualError);

    // AggregateError from pg driver
    if (actualError instanceof AggregateError) {
      const outerCode = (actualError as any).code;
      if (outerCode === 'ETIMEDOUT' || outerCode === 'ECONNRESET' || outerCode === 'ECONNREFUSED') {
        console.error(`[DB] Query error will wait and retry`);
        return;
      }
    }

    console.error('Unhandled rejection:', reason);
    process.exit(1);
  });
}

main();
