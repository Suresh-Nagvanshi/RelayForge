export interface UrlValidationResult {
  valid: boolean;
  normalizedHostname?: string;
  canonicalUrl?: string;
  error?: string;
}

export function normalizeHostname(rawUrl: string): string {
  const parsed = new URL(rawUrl);
  return parsed.hostname.toLowerCase().replace(/\.+$/, '');
}

function parseIpv4ToUint32(host: string): number | null {
  const parts = host.split('.');
  if (parts.length !== 4) return null;

  let value = 0;
  for (const part of parts) {
    if (!/^\d{1,3}$/.test(part)) return null;
    if (part.length > 1 && part.startsWith('0')) return null;
    const octet = Number.parseInt(part, 10);
    if (octet < 0 || octet > 255) return null;
    value = ((value << 8) | octet) >>> 0;
  }
  return value;
}

function isProhibitedIpv4Uint32(ip: number): boolean {
  const inCidr = (base: number, prefixLen: number): boolean => {
    const mask = prefixLen === 0 ? 0 : (0xffffffff << (32 - prefixLen)) >>> 0;
    return (ip & mask) === (base & mask);
  };

  return (
    inCidr(0x00000000, 8) || // 0.0.0.0/8 (Unspecified / "this" network)
    inCidr(0x0a000000, 8) || // 10.0.0.0/8 (Private)
    inCidr(0x64400000, 10) || // 100.64.0.0/10 (CGNAT)
    inCidr(0x7f000000, 8) || // 127.0.0.0/8 (Loopback)
    inCidr(0xa9fe0000, 16) || // 169.254.0.0/16 (Link-local)
    inCidr(0xac100000, 12) || // 172.16.0.0/12 (Private)
    inCidr(0xc0000000, 24) || // 192.0.0.0/24 (IETF Protocol Assignments)
    inCidr(0xc0000200, 24) || // 192.0.2.0/24 (TEST-NET-1)
    inCidr(0xc0a80000, 16) || // 192.168.0.0/16 (Private)
    inCidr(0xc6120000, 15) || // 198.18.0.0/15 (Benchmarking)
    inCidr(0xc6336400, 24) || // 198.51.100.0/24 (TEST-NET-2)
    inCidr(0xcb007100, 24) || // 203.0.113.0/24 (TEST-NET-3)
    inCidr(0xe0000000, 4) || // 224.0.0.0/4 (Multicast)
    inCidr(0xf0000000, 4) // 240.0.0.0/4 (Reserved & 255.255.255.255 Broadcast)
  );
}

function parseIpv6ToGroups(rawHost: string): number[] | null {
  if (!rawHost.startsWith('[') || !rawHost.endsWith(']')) {
    return null;
  }
  const inner = rawHost.slice(1, -1).toLowerCase();
  if (!inner) return null;

  // Handle IPv4-mapped suffix (e.g. ::ffff:127.0.0.1)
  const lastColon = inner.lastIndexOf(':');
  let ipv4Tail: number | null = null;
  let ipv6Part = inner;

  if (lastColon !== -1 && inner.slice(lastColon + 1).includes('.')) {
    ipv4Tail = parseIpv4ToUint32(inner.slice(lastColon + 1));
    if (ipv4Tail === null) return null;
    ipv6Part = inner.slice(0, lastColon);
    if (ipv6Part.endsWith(':')) {
      ipv6Part += '0';
    }
  }

  const halves = ipv6Part.split('::');
  if (halves.length > 2) return null;

  const parseHalf = (s: string): number[] | null => {
    if (!s) return [];
    const parts = s.split(':');
    const nums: number[] = [];
    for (const p of parts) {
      if (!/^[0-9a-f]{1,4}$/.test(p)) return null;
      nums.push(Number.parseInt(p, 16));
    }
    return nums;
  };

  const left = parseHalf(halves[0]);
  if (!left) return null;
  const right = halves.length === 2 ? parseHalf(halves[1]) : [];
  if (!right) return null;

  const targetGroups = ipv4Tail !== null ? 6 : 8;
  const missing = targetGroups - (left.length + right.length);
  if (halves.length === 1 && missing !== 0) return null;
  if (halves.length === 2 && missing < 0) return null;

  const groups = [...left, ...Array<number>(Math.max(0, missing)).fill(0), ...right];
  if (ipv4Tail !== null) {
    groups.push((ipv4Tail >>> 16) & 0xffff, ipv4Tail & 0xffff);
  }
  return groups.length === 8 ? groups : null;
}

function isProhibitedIpv6(groups: number[]): boolean {
  const isAllZeroPrefix96 = groups.slice(0, 6).every((g) => g === 0);
  // ::/128 (Unspecified) and ::1/128 (Loopback)
  if (isAllZeroPrefix96 && groups[6] === 0 && (groups[7] === 0 || groups[7] === 1)) {
    return true;
  }
  // ::/96 (Deprecated IPv4-compatible IPv6)
  if (isAllZeroPrefix96) {
    const ipv4 = ((groups[6] << 16) | groups[7]) >>> 0;
    return isProhibitedIpv4Uint32(ipv4);
  }
  // ::ffff:0:0/96 (IPv4-mapped IPv6)
  if (
    groups[0] === 0 &&
    groups[1] === 0 &&
    groups[2] === 0 &&
    groups[3] === 0 &&
    groups[4] === 0 &&
    groups[5] === 0xffff
  ) {
    const ipv4 = ((groups[6] << 16) | groups[7]) >>> 0;
    return isProhibitedIpv4Uint32(ipv4);
  }
  // 2002::/16 (6to4 transition): embedded IPv4 in groups[1] and groups[2]
  if (groups[0] === 0x2002) {
    const ipv4 = ((groups[1] << 16) | groups[2]) >>> 0;
    return isProhibitedIpv4Uint32(ipv4);
  }
  // 2001:0000::/32 (Teredo transition)
  if (groups[0] === 0x2001 && groups[1] === 0x0000) {
    return true;
  }
  // 2001:db8::/32 (Documentation)
  if (groups[0] === 0x2001 && groups[1] === 0x0db8) {
    return true;
  }
  // 2001:2::/48 (Benchmarking)
  if (groups[0] === 0x2001 && groups[1] === 0x0002 && groups[2] === 0x0000) {
    return true;
  }
  // fc00::/7 (Unique-local)
  if ((groups[0] & 0xfe00) === 0xfc00) {
    return true;
  }
  // fe80::/10 (Link-local)
  if ((groups[0] & 0xffc0) === 0xfe80) {
    return true;
  }
  // ff00::/8 (Multicast)
  if ((groups[0] & 0xff00) === 0xff00) {
    return true;
  }
  return false;
}

/**
 * Validates a webhook destination URL for HTTPS-only, port, credential, and SSRF checks.
 * Note: Application-level URL validation cannot prevent DNS rebinding on its own;
 * see docs/architecture.md for residual DNS-rebinding limitations.
 */
export function validateDestinationUrl(rawUrl: string): UrlValidationResult {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    return { valid: false, error: 'Invalid URL format' };
  }

  if (parsed.protocol !== 'https:') {
    return { valid: false, error: 'Only HTTPS destination URLs are supported' };
  }

  if (parsed.username || parsed.password) {
    return { valid: false, error: 'Destination URL must not contain credentials' };
  }

  if (parsed.port !== '' && parsed.port !== '443') {
    return { valid: false, error: 'Only default HTTPS port 443 is permitted' };
  }

  const hostname = parsed.hostname.toLowerCase().replace(/\.+$/, '');
  if (!hostname) {
    return { valid: false, error: 'Destination URL must include a hostname' };
  }

  if (
    hostname === 'localhost' ||
    hostname.endsWith('.localhost') ||
    hostname.endsWith('.local') ||
    hostname.endsWith('.internal')
  ) {
    return { valid: false, error: 'Destination hostname is not permitted' };
  }

  const canonicalUrl = parsed.toString();

  const ipv4 = parseIpv4ToUint32(hostname);
  if (ipv4 !== null) {
    if (isProhibitedIpv4Uint32(ipv4)) {
      return { valid: false, error: 'Destination IPv4 address is not permitted' };
    }
    return { valid: true, normalizedHostname: hostname, canonicalUrl };
  }

  if (hostname.startsWith('[') || hostname.includes(':')) {
    const ipv6 = parseIpv6ToGroups(hostname);
    if (!ipv6 || isProhibitedIpv6(ipv6)) {
      return { valid: false, error: 'Destination IPv6 address is not permitted' };
    }
    return { valid: true, normalizedHostname: hostname, canonicalUrl };
  }

  // Reject single-label numeric/hex/octal hostnames (e.g. 2130706433, 0x7f000001)
  if (/^(0x[0-9a-f]+|\d+)$/i.test(hostname)) {
    return { valid: false, error: 'Numeric hostnames are not permitted' };
  }

  return { valid: true, normalizedHostname: hostname, canonicalUrl };
}
