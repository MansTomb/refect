export interface ServerLogBudget {
  readonly maxRows: number;
  readonly maxAgeMs: number;
  readonly compactEveryWrites: number;
}

export type Tier1GroupLimit = number | ((group: string) => number);

export interface ClientMetadataBudget {
  readonly maxBytes: number;
  readonly maxTier1Groups: number;
  readonly maxTier1ItemsPerGroup: Tier1GroupLimit;
}

export const resolveTier1GroupLimit = (budget: ClientMetadataBudget, group: string): number =>
  typeof budget.maxTier1ItemsPerGroup === "function"
    ? budget.maxTier1ItemsPerGroup(group)
    : budget.maxTier1ItemsPerGroup;

export interface AssetCacheBudget {
  readonly maxBytes: number;
  readonly maxQuotaFraction: number;
  readonly maxSingleItemBytes: number;
}

export const defaultServerLogBudget: ServerLogBudget = {
  maxRows: 100_000,
  maxAgeMs: 7 * 24 * 60 * 60 * 1000,
  compactEveryWrites: 500,
};

export const defaultClientMetadataBudget: ClientMetadataBudget = {
  maxBytes: 30 * 1024 * 1024,
  maxTier1Groups: 200,
  maxTier1ItemsPerGroup: 50,
};

export const defaultWebAssetBudget: AssetCacheBudget = {
  maxBytes: 150 * 1024 * 1024,
  maxQuotaFraction: 0.05,
  maxSingleItemBytes: 8 * 1024 * 1024,
};

export const defaultDesktopAssetBudget: AssetCacheBudget = {
  maxBytes: 300 * 1024 * 1024,
  maxQuotaFraction: 1,
  maxSingleItemBytes: 8 * 1024 * 1024,
};

export interface SizedLruItem {
  readonly key: string;
  readonly bytes: number;
  readonly lastUsedAt: number;
  readonly pinned?: boolean | undefined;
}

export const effectiveBudgetBytes = (
  budget: AssetCacheBudget,
  quotaBytes: number | null | undefined,
): number => {
  if (
    quotaBytes === null ||
    quotaBytes === undefined ||
    !Number.isFinite(quotaBytes) ||
    quotaBytes <= 0
  ) {
    return budget.maxBytes;
  }
  const quotaCap = Math.floor(quotaBytes * budget.maxQuotaFraction);
  return Math.max(0, Math.min(budget.maxBytes, quotaCap));
};

export const fitsSingleItemLimit = (budget: AssetCacheBudget, bytes: number): boolean =>
  bytes >= 0 && bytes <= budget.maxSingleItemBytes;

export const selectLruEvictions = (
  items: ReadonlyArray<SizedLruItem>,
  incomingBytes: number,
  maxBytes: number,
): ReadonlyArray<string> => {
  const totalBytes = items.reduce((sum, item) => sum + Math.max(0, item.bytes), 0);
  let projected = totalBytes + Math.max(0, incomingBytes);
  if (projected <= maxBytes) return [];
  const candidates = items
    .filter((item) => item.pinned !== true)
    .toSorted((a, b) => a.lastUsedAt - b.lastUsedAt || a.key.localeCompare(b.key));
  const evict: Array<string> = [];
  for (const candidate of candidates) {
    if (projected <= maxBytes) break;
    evict.push(candidate.key);
    projected -= Math.max(0, candidate.bytes);
  }
  return evict;
};

const utf8Encoder = new TextEncoder();

export const estimateUtf8Bytes = (text: string): number => utf8Encoder.encode(text).byteLength;
