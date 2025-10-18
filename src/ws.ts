import { config as dotenvCfg } from 'dotenv';
import { ethers } from 'ethers';
import WebSocket from 'ws';
import { ExchangeType, InfoType, SPOT_ASSET_INDEX_OFFSET, WSS_URLS } from './constants';
import { orderToWire, orderWireToAction, signL1Action } from './signing';
import type {
  AllMids,
  CancelOrderRequest,
  ExchangeApiResponse,
  FrontendOpenOrders,
  HyperliquidPerpAssetInfo,
  MetaAndAssetCtxs,
  OrderRequest,
  OrderResponse,
  ParsedPostResponse,
  SpotMetaAndAssetCtxs,
  UserOrderHistoryEntry,
  WsOrder,
  WsPostResponse,
} from './types';
dotenvCfg();

const IS_MAINNET = process.env.ENV === 'mainnet';
const SIZE_RATIO_RELATIVE_TO_TARGET_WALLET = parseFloat(process.env.SIZE_RATIO_RELATIVE_TO_TARGET_WALLET as string) || null;
const CUSTOM_LEVERAGE_TYPE = process.env.CUSTOM_LEVERAGE_TYPE;
const CUSTOM_LEVERAGE = parseInt(process.env.CUSTOM_LEVERAGE as string) || null;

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
  walletPrivateKey?: string;
  wsUrl: string; // default mainnet
  walletToTrackAndCopy?: string;
  reconnectMaxRetries: number;
};

class AssetNameToIdxCache {
  private static cache = new Map<string, { index: number; usdPrice: number; szDecimals: number }>();

  async init(ws: HyperliquidWS) {
    if (AssetNameToIdxCache.cache.size !== 0) return;

    const newMap = AssetNameToIdxCache.cache;
    const spot = await ws.getSpotCtx();

    const [{ universe, tokens }, ctxs] = spot;
    universe?.forEach((v) => {
      const baseToken = tokens[v.tokens[0]]!;
      const ctx = ctxs.find((c) => c.coin === v.name);
      newMap.set(v.name, { index: SPOT_ASSET_INDEX_OFFSET + v.index, usdPrice: ctx?.midPx ? parseFloat(ctx.midPx) : 0, szDecimals: baseToken.szDecimals });
    });

    const perps = await ws.getPerpsCtx();
    {
      const [{ universe }, ctxs] = perps;
      universe?.forEach((v, idx) => {
        const ctx = ctxs[idx];
        newMap.set(v.name, { index: idx, usdPrice: ctx?.midPx ? parseFloat(ctx.midPx) : 0, szDecimals: v.szDecimals });
      });
    }
    console.log(`BTC: ${JSON.stringify(newMap.get('BTC'))} \nETH: ${JSON.stringify(newMap.get('ETH'))}`);
  }

  /**
   *
   * @param asset
   * `BTC`, `ETH`, .. for perps
   *
   * `@1`, `@2`, ... for spot
   * @returns
   */
  public static getSpotTokenInfo(asset: string) {
    return AssetNameToIdxCache.cache.get(asset);
  }
}

export class HyperliquidWS {
  private wsUrl: string | undefined = undefined;
  private ws: WebSocket | null = null;
  private wallet: ethers.Wallet;
  private lastRecvAt = 0;
  private hbTimer: NodeJS.Timeout | null = null;
  private reconnectAttempts = 0;
  private maxReconnects = 0;

  private indexCache = new AssetNameToIdxCache();
  private _crossOrderMap = new Map<number, { oid: number; sz: string }>();

  private walletCopying: string;

  private _reqCounter = 0;
  private _postResults = new Map<number, ParsedPostResponse>();
  private _lastNonceTs = 0;
  private _cachedLeverage = new Map<string, { type: 'isolated' | 'cross'; value: number }>();

  constructor(cfg: Config) {
    this.wsUrl = cfg.wsUrl;
    this.maxReconnects = cfg.reconnectMaxRetries;
    if (!cfg.walletToTrackAndCopy) throw new Error('WALLET_TO_COPY not provided');
    this.walletCopying = cfg.walletToTrackAndCopy;
    if (!cfg.walletPrivateKey) throw new Error('WALLET_PK not provided');
    this.wallet = new ethers.Wallet(cfg.walletPrivateKey);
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

  private async makeWsRequest<T>(type: 'info' | 'exchange', payload: any): Promise<T> {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) throw new Error(`[WS] not connected ${this.ws?.readyState}`);
    this._reqCounter++;
    const reqID = this._reqCounter;
    await this._sendMessage(
      JSON.stringify({
        method: 'post',
        id: reqID,
        request: {
          type: type === 'exchange' ? 'action' : type,
          payload,
        },
      })
    );
    const r = await this._getResult(reqID);
    const result = type === 'info' ? (r.payload.data as T) : (r.payload as T);
    return result;
  }

  public async getSpotCtx() {
    return await this.makeWsRequest<SpotMetaAndAssetCtxs>('info', { type: InfoType.SPOT_META_AND_ASSET_CTXS });
  }

  public async getPerpsCtx() {
    return await this.makeWsRequest<MetaAndAssetCtxs>('info', { type: InfoType.PERPS_META_AND_ASSET_CTXS });
  }

  public async getUserLeverage(addr: string, coin: string) {
    return (
      await this.makeWsRequest<HyperliquidPerpAssetInfo>('info', {
        type: InfoType.USER_ASSET_DATA_PERPS,
        user: addr,
        coin,
      })
    ).leverage;
  }

  public async getOpenOrdersEx(addr: string) {
    return await this.makeWsRequest<FrontendOpenOrders>('info', {
      type: InfoType.FRONTEND_OPEN_ORDERS,
      user: addr,
    });
  }

  public async getOrderStatus(addr: string, oid: number) {
    return (
      await this.makeWsRequest<{ order: UserOrderHistoryEntry }>('info', {
        type: InfoType.ORDER_STATUS,
        user: addr,
        oid,
      })
    ).order;
  }

  private async subscribeAll() {
    console.log('[WS] subscribing to wallets', this.walletCopying);

    this.send({
      method: 'subscribe',
      subscription: { type: 'allMids' }, // dex optional: first perp dex includes spot mids
    });
    console.log('[WS] subscribe sent: allMids');

    await this.send({
      method: 'subscribe',
      subscription: { type: 'orderUpdates', user: this.walletCopying }, // Perps
    });

    console.log('[WS] subscribe sent: orderUpdates for', this.walletCopying);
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
          try {
            this.handleUserWsOrder(msg.data as WsOrder[]);
          } catch (e) {
            console.error(`[WS] something went wrong when handle these orders \nError:${e}\n`, msg.data);
          }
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
      const objRef = AssetNameToIdxCache.getSpotTokenInfo(k);
      if (objRef) objRef.usdPrice = parseFloat(v);
    }
  }

  // Not suitable for tracking bot accounts that place orders at high freq
  async handleUserWsOrder(orderUpdates: WsOrder[]) {
    if (!orderUpdates.length) return;
    let openOrdersEx: FrontendOpenOrders | undefined = undefined;
    const user = this.walletCopying;
    for (const { status, order } of orderUpdates) {
      console.log(status, order);
      if (status === 'open') {
        if (!openOrdersEx) openOrdersEx = await this.getOpenOrdersEx(user);
        let orderEx = openOrdersEx.find((v) => v.oid === order.oid);
        if (!orderEx) {
          const _order = await this.getOrderStatus(this.walletCopying, order.oid);
          if (_order?.order) {
            orderEx = _order.order;
          } else throw new Error(`[${user}]Order #${order.oid} not found under frontend orders\n${JSON.stringify(openOrdersEx, undefined, 2)}`);
        }
        // If perp trade make sure correct leverage
        if (!order.coin.startsWith('@')) {
          if (CUSTOM_LEVERAGE_TYPE && CUSTOM_LEVERAGE) {
            await this.updateLeverageAction(order.coin, CUSTOM_LEVERAGE_TYPE === 'isolated' ? 'isolated' : 'cross', CUSTOM_LEVERAGE);
          } else {
            const userLeverage = await this.getUserLeverage(this.walletCopying, order.coin);
            await this.updateLeverageAction(order.coin, userLeverage.type, userLeverage.value);
          }
        }
        // check size
        if (SIZE_RATIO_RELATIVE_TO_TARGET_WALLET && SIZE_RATIO_RELATIVE_TO_TARGET_WALLET !== 1) {
          const c = AssetNameToIdxCache.getSpotTokenInfo(order.coin);
          if (!c) throw new Error(`[${user}]Token not found in cache ${order.coin}`);
          const sz = parseFloat(order.sz) * SIZE_RATIO_RELATIVE_TO_TARGET_WALLET;
          // Now round to szDecimals
          order.sz = (Math.floor(sz * 10 ** c.szDecimals) / 10 ** c.szDecimals).toString();
        }
        const orderT = orderEx.orderType.toLowerCase();
        const r = await this.placeOrder({
          asset: order.coin,
          is_buy: order.side === 'B' ? true : false,
          limit_px: order.limitPx,
          order_type:
            orderEx.triggerCondition !== 'N/A'
              ? {
                  trigger: {
                    tpsl: orderT.includes('take profit') ? 'tp' : 'sl',
                    isMarket: orderT.includes('market') ? true : false,
                    triggerPx: orderEx.triggerPx,
                  },
                }
              : {
                  limit: { tif: orderEx.tif || 'Gtc' },
                },
          reduce_only: orderEx.reduceOnly,
          sz: order.sz,
        });
        if (r.status === 'err') {
          throw new Error(JSON.stringify(r.response, undefined, 2));
        }
        let oid = 0;
        const v = r.response.data.statuses.find((v) => {
          if (v.resting) oid = v.resting.oid;
          else oid = v.filled?.oid!;
        });
        this._crossOrderMap.set(order.oid, { oid, sz: order.sz });
      } else if (status.includes('cancel') || status.includes('rejected')) {
        // Just cancel
        const localOid = this._crossOrderMap.get(order.oid)?.oid;
        if (!localOid) continue;
        const r = await this.cancelOrderAction([
          {
            coin: order.coin,
            o: localOid,
          },
        ]);
        if (r.status === 'err') throw new Error(JSON.stringify(r.response, undefined, 2));
        this._crossOrderMap.delete(order.oid);
      }
    }
  }

  async updateLeverageAction(symbol: string, leverageMode: 'cross' | 'isolated', leverage: number) {
    const cached = this._cachedLeverage.get(symbol);
    if (cached && cached.type === leverageMode && cached.value === leverage) return true;
    const idx = AssetNameToIdxCache.getSpotTokenInfo(symbol);
    const action = {
      type: ExchangeType.UPDATE_LEVERAGE,
      asset: idx?.index,
      isCross: leverageMode === 'cross',
      leverage: leverage,
    };
    const nonce = this.getNonce();
    const signature = await signL1Action(this.wallet, action, null, nonce, IS_MAINNET);
    const payload = { action, nonce, signature };
    const res = await this.makeWsRequest<ExchangeApiResponse>('exchange', payload);
    if (res.status === 'ok') {
      this._cachedLeverage.set(symbol, { type: leverageMode, value: leverage });
      return true;
    }
    throw new Error(`leverage update failed ${JSON.stringify(res)}`);
  }

  async cancelOrderAction(cancelRequests: CancelOrderRequest[]) {
    const cancelsWithIndices = await Promise.all(
      cancelRequests.map(async (req) => ({
        ...req,
        a: AssetNameToIdxCache.getSpotTokenInfo(req.coin)?.index,
      }))
    );

    const action = {
      type: ExchangeType.CANCEL,
      cancels: cancelsWithIndices.map(({ a, o }) => ({ a, o })),
    };

    const nonce = this.getNonce();
    const signature = await signL1Action(this.wallet, action, null, nonce, IS_MAINNET);
    const payload = { action, nonce, signature };
    return await this.makeWsRequest<OrderResponse>('exchange', payload);
  }

  async placeOrder(orderRequest: OrderRequest) {
    const grouping = 'na';
    let builder = orderRequest.builder;

    // builder address to lowercase
    if (builder) {
      builder = {
        ...builder,
        address: builder.address.toLowerCase(),
      };
    }

    try {
      let assetIndex = AssetNameToIdxCache.getSpotTokenInfo(orderRequest.asset);
      if (!assetIndex) throw new Error(`Unable to find asset ${orderRequest.asset} when placing order`);

      const orderWires = [orderToWire(orderRequest, assetIndex.index)];
      const actions = orderWireToAction(orderWires, grouping, builder);
      const nonce = this.getNonce();
      const signature = await signL1Action(this.wallet, actions, null, nonce, IS_MAINNET);

      const payload = { action: actions, nonce, signature };
      return this.makeWsRequest<OrderResponse>('exchange', payload);
    } catch (error) {
      throw error;
    }
  }

  private getNonce(): number {
    const timestamp = Date.now();
    // Ensure the nonce is always greater than the previous one
    if (timestamp <= this._lastNonceTs) this._lastNonceTs += 1;
    else this._lastNonceTs = timestamp;
    return this._lastNonceTs;
  }
}

async function main() {
  const rt = new HyperliquidWS({
    wsUrl: IS_MAINNET ? WSS_URLS.PRODUCTION : WSS_URLS.TESTNET,
    reconnectMaxRetries: 5,
    walletToTrackAndCopy: process.env.WALLET_TO_COPY as string,
    walletPrivateKey: process.env.WALLET_PK as string,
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
