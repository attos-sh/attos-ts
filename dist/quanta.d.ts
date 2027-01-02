export declare const QUANTA_SCALE = 1000000000n;
/** Parse an exact gateway decimal string into scaled 10^9 BigInt quanta, returning null on invalid input. */
export declare function parseQuanta(raw: string): bigint | null;
/** Format a scaled 10^9 BigInt quanta value as an exact decimal string without floats. */
export declare function formatQuanta(quanta: bigint): string;
