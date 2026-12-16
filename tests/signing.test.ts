import { describe, expect, it } from 'vitest';
import {
  decryptSecret,
  encryptSecret,
  signPayload,
  verifySignature,
} from '../src/services/signing.service.js';

const MASTER_KEY_HEX = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef';
const WRONG_KEY_HEX = 'fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210';

describe('SigningService (Stage 7A)', () => {
  it('encrypts and decrypts secrets with AES-256-GCM using unique random IVs', async () => {
    const secret = 'whsec_test_secret_12345';
    const enc1 = await encryptSecret(secret, MASTER_KEY_HEX);
    const enc2 = await encryptSecret(secret, MASTER_KEY_HEX);

    expect(enc1).toMatch(/^v1:[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+$/);
    expect(enc1).not.toBe(enc2);
    expect(enc1).not.toContain(secret);

    expect(await decryptSecret(enc1, MASTER_KEY_HEX)).toBe(secret);
    expect(await decryptSecret(enc2, MASTER_KEY_HEX)).toBe(secret);
  });

  it('rejects wrong master key, tampered ciphertext, and invalid key formats', async () => {
    const enc = await encryptSecret('whsec_secret', MASTER_KEY_HEX);

    await expect(decryptSecret(enc, WRONG_KEY_HEX)).rejects.toThrow();

    const parts = enc.split(':');
    const tampered = `${parts[0]}:${parts[1]}:AAAA${parts[2].slice(4)}`;
    await expect(decryptSecret(tampered, MASTER_KEY_HEX)).rejects.toThrow();

    await expect(encryptSecret('whsec_secret', 'short_key')).rejects.toThrow();
    await expect(decryptSecret('v2:abc:def', MASTER_KEY_HEX)).rejects.toThrow();
  });

  it('signs and verifies exact payload JSON with HMAC-SHA256', async () => {
    const secret = 'whsec_signing_key';
    const ts = 1_700_000_000;
    const rawPayload = '{"b":2,"a":1}';

    const sig = await signPayload(secret, ts, rawPayload);
    expect(sig).toMatch(/^t=1700000000,v1=[0-9a-f]{64}$/);

    expect(await verifySignature(secret, ts, rawPayload, sig)).toBe(true);
    // Modified payload fails
    expect(await verifySignature(secret, ts, '{"a":1,"b":2}', sig)).toBe(false);
    // Modified timestamp fails
    expect(await verifySignature(secret, ts + 1, rawPayload, sig)).toBe(false);
    // Malformed signature fails
    expect(await verifySignature(secret, ts, rawPayload, 'v1=bad')).toBe(false);
  });
});
