declare namespace NodeJS {
  interface ProcessEnv {
    ENV: string;
    WALLET_TO_COPY: string;
    WALLET_PK: string;
    CUSTOM_LEVERAGE_TYPE: string;
    CUSTOM_LEVERAGE: string;
    SIZE_RATIO_RELATIVE_TO_TARGET_WALLET: string;
  }
}
