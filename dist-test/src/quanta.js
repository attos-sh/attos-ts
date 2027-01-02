export const QUANTA_SCALE = 1000000000n;
const QUANTA_RE = /^(-)?([0-9]+)(?:\.([0-9]{1,9}))?$/;
/** Parse an exact gateway decimal string into scaled 10^9 BigInt quanta, returning null on invalid input. */
export function parseQuanta(raw) {
    const m = QUANTA_RE.exec(raw);
    if (!m) {
        return null;
    }
    const neg = m[1] === "-";
    const whole = BigInt(m[2]);
    const fracStr = (m[3] ?? "").padEnd(9, "0");
    const frac = BigInt(fracStr);
    let scaled = whole * QUANTA_SCALE + frac;
    if (scaled === 0n) {
        return 0n;
    }
    if (neg) {
        scaled = -scaled;
    }
    return scaled;
}
/** Format a scaled 10^9 BigInt quanta value as an exact decimal string without floats. */
export function formatQuanta(quanta) {
    if (quanta === 0n) {
        return "0";
    }
    const neg = quanta < 0n;
    const abs = neg ? -quanta : quanta;
    const whole = abs / QUANTA_SCALE;
    const frac = (abs % QUANTA_SCALE).toString().padStart(9, "0").replace(/0+$/, "");
    const sign = neg ? "-" : "";
    return frac.length > 0 ? `${sign}${whole.toString()}.${frac}` : `${sign}${whole.toString()}`;
}
