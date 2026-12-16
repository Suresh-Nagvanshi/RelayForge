const encoder = new TextEncoder();
const decoder = new TextDecoder();

const VERSION_PREFIX = 'v1';
const IV_LENGTH_BYTES = 12;
const KEY_LENGTH_BYTES = 32;
const GCM_TAG_MIN_BYTES = 16;

function toBase64(bytes: Uint8Array): string {
  let binary = '';
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary);
}

function fromBase64(b64: string): Uint8Array {
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(b64) || b64.length % 4 !== 0) {
    throw new Error('Invalid base64 encoding');
  }
  const binary = atob(b64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

function toHex(bytes: Uint8Array): string {
  let hex = '';
  for (let i = 0; i < bytes.length; i++) {
    hex += bytes[i].toString(16).padStart(2, '0');
  }
  return hex;
}

function fromHex(hex: string): Uint8Array {
  if (!/^[0-9a-fA-F]+$/.test(hex) || hex.length % 2 !== 0) {
    throw new Error('Invalid hex encoding');
  }
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

function decodeMasterKey(masterKey: string): Uint8Array {
  if (!masterKey || typeof masterKey !== 'string') {
    throw new Error('Missing master key');
  }

  let keyBytes: Uint8Array;
  if (/^[0-9a-fA-F]{64}$/.test(masterKey)) {
    keyBytes = fromHex(masterKey);
  } else {
    keyBytes = fromBase64(masterKey);
  }

  if (keyBytes.length !== KEY_LENGTH_BYTES) {
    throw new Error('Master key must decode to exactly 32 bytes');
  }
  return keyBytes;
}

async function importAesKey(
  masterKey: string,
  usages: Array<'encrypt' | 'decrypt'>,
): Promise<CryptoKey> {
  const raw = decodeMasterKey(masterKey);
  return crypto.subtle.importKey('raw', raw, { name: 'AES-GCM' }, false, usages);
}

async function importHmacKey(
  secret: string,
  usages: Array<'sign' | 'verify'>,
): Promise<CryptoKey> {
  if (!secret || typeof secret !== 'string') {
    throw new Error('Signing secret must be a non-empty string');
  }
  return crypto.subtle.importKey(
    'raw',
    encoder.encode(secret),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    usages,
  );
}

export async function encryptSecret(plaintextSecret: string, masterKey: string): Promise<string> {
  if (!plaintextSecret || typeof plaintextSecret !== 'string') {
    throw new Error('Plaintext secret must be a non-empty string');
  }

  const key = await importAesKey(masterKey, ['encrypt']);
  const iv = crypto.getRandomValues(new Uint8Array(IV_LENGTH_BYTES));
  const ciphertextBuf = await crypto.subtle.encrypt(
    { name: 'AES-GCM', iv },
    key,
    encoder.encode(plaintextSecret),
  );

  return `${VERSION_PREFIX}:${toBase64(iv)}:${toBase64(new Uint8Array(ciphertextBuf))}`;
}

export async function decryptSecret(encryptedSecret: string, masterKey: string): Promise<string> {
  if (!encryptedSecret || typeof encryptedSecret !== 'string') {
    throw new Error('Encrypted secret must be a non-empty string');
  }

  const parts = encryptedSecret.split(':');
  if (parts.length !== 3 || parts[0] !== VERSION_PREFIX) {
    throw new Error('Unsupported encrypted secret format');
  }

  const iv = fromBase64(parts[1]);
  if (iv.length !== IV_LENGTH_BYTES) {
    throw new Error('Invalid IV length');
  }

  const ciphertext = fromBase64(parts[2]);
  if (ciphertext.length < GCM_TAG_MIN_BYTES) {
    throw new Error('Invalid ciphertext length');
  }

  const key = await importAesKey(masterKey, ['decrypt']);
  const plaintextBuf = await crypto.subtle.decrypt(
    { name: 'AES-GCM', iv },
    key,
    ciphertext,
  );

  return decoder.decode(plaintextBuf);
}

export async function signPayload(
  secret: string,
  timestampSeconds: number,
  exactPayloadJson: string,
): Promise<string> {
  if (!Number.isInteger(timestampSeconds) || timestampSeconds < 0) {
    throw new Error('Invalid timestamp');
  }

  const key = await importHmacKey(secret, ['sign']);
  const message = `${timestampSeconds}.${exactPayloadJson}`;
  const sigBuf = await crypto.subtle.sign('HMAC', key, encoder.encode(message));
  const digestHex = toHex(new Uint8Array(sigBuf));

  return `t=${timestampSeconds},v1=${digestHex}`;
}

export async function verifySignature(
  secret: string,
  timestampSeconds: number,
  exactPayloadJson: string,
  suppliedSignature: string,
): Promise<boolean> {
  if (!Number.isInteger(timestampSeconds) || timestampSeconds < 0) {
    return false;
  }
  if (!suppliedSignature || typeof suppliedSignature !== 'string') {
    return false;
  }

  const match = /^t=(\d+),v1=([0-9a-f]{64})$/.exec(suppliedSignature.trim());
  if (!match) {
    return false;
  }

  const sigTimestamp = Number.parseInt(match[1], 10);
  if (sigTimestamp !== timestampSeconds) {
    return false;
  }

  const key = await importHmacKey(secret, ['verify']);
  const sigBytes = fromHex(match[2]);
  const message = `${timestampSeconds}.${exactPayloadJson}`;

  return crypto.subtle.verify('HMAC', key, sigBytes, encoder.encode(message));
}
