import { describe, expect, it, vi } from 'vitest';
import { DeliveryService } from '../src/services/delivery.service.js';
import { normalizeHostname, validateDestinationUrl } from '../src/utils/url-validator.js';

describe('SSRF Protection — validateDestinationUrl (Stage 7C)', () => {
  it('accepts valid public HTTPS hostnames and explicit port 443', () => {
    expect(validateDestinationUrl('https://webhooks.example.com/events')).toEqual({
      valid: true,
      normalizedHostname: 'webhooks.example.com',
      canonicalUrl: 'https://webhooks.example.com/events',
    });
    expect(validateDestinationUrl('https://API.Example.COM:443/events')).toEqual({
      valid: true,
      normalizedHostname: 'api.example.com',
      canonicalUrl: 'https://api.example.com/events',
    });
    expect(validateDestinationUrl('https://example.com./events')).toEqual({
      valid: true,
      normalizedHostname: 'example.com',
      canonicalUrl: 'https://example.com./events',
    });
    expect(validateDestinationUrl('https://xn--bcher-kva.example/events').valid).toBe(true);
  });

  it('keeps hostname normalization consistent with Durable Object rate limiting', () => {
    const res = validateDestinationUrl('https://API.Example.COM.:443/v1/hook?a=1');
    expect(res.valid).toBe(true);
    expect(res.normalizedHostname).toBe(
      normalizeHostname('https://api.example.com/other-path'),
    );
  });

  it('rejects HTTP, credentials, and non-443 ports', () => {
    expect(validateDestinationUrl('http://example.com/hook').valid).toBe(false);
    expect(validateDestinationUrl('https://user:pass@example.com/hook').valid).toBe(false);
    expect(validateDestinationUrl('https://example.com:8443/hook').valid).toBe(false);
    expect(validateDestinationUrl('https://example.com:22/hook').valid).toBe(false);
  });

  it('rejects localhost, private, loopback, link-local, CGNAT, benchmarking, multicast, and reserved IPv4', () => {
    const blocked = [
      'https://localhost/hook',
      'https://sub.localhost/hook',
      'https://127.0.0.1/hook',
      'https://10.0.0.1/hook',
      'https://172.16.0.1/hook',
      'https://192.168.1.1/hook',
      'https://169.254.169.254/latest/meta-data',
      'https://100.64.0.1/hook',
      'https://198.18.0.1/hook',
      'https://224.0.0.1/hook',
      'https://240.0.0.1/hook',
      'https://255.255.255.255/hook',
      'https://0.0.0.0/hook',
      'https://2130706433/hook',
      'https://0x7f000001/hook',
    ];

    for (const url of blocked) {
      expect(validateDestinationUrl(url).valid, `Expected ${url} to be rejected`).toBe(false);
    }
  });

  it('rejects IPv6 loopback, unspecified, unique-local, link-local, multicast, and IPv4-mapped private', () => {
    const blocked = [
      'https://[::1]/hook',
      'https://[::]/hook',
      'https://[fc00::1]/hook',
      'https://[fd12:3456::1]/hook',
      'https://[fe80::1]/hook',
      'https://[ff02::1]/hook',
      'https://[::ffff:127.0.0.1]/hook',
      'https://[::ffff:169.254.169.254]/hook',
      'https://[::ffff:10.0.0.1]/hook',
      'https://[::127.0.0.1]/hook',
      'https://[2002:7f00:0001::1]/hook',
      'https://[2001:0000:4136:e378:8000:63bf:3fff:fdd2]/hook',
      'https://[2001:db8::1]/hook',
      'https://[2001:2::1]/hook',
    ];

    for (const url of blocked) {
      expect(validateDestinationUrl(url).valid, `Expected ${url} to be rejected`).toBe(false);
    }
    // Public IPv6 (e.g. 2606:4700:4700::1111) remains allowed
    expect(validateDestinationUrl('https://[2606:4700:4700::1111]/hook').valid).toBe(true);
  });

  it('uses canonicalUrl and redirect: manual in outbound fetch', async () => {
    const fetchMock = vi.fn(async () => new Response('ok', { status: 200 }));
    const service = new DeliveryService(fetchMock as unknown as typeof fetch);

    await service.deliver({
      jobId: 'job_1',
      attemptId: 'att_1',
      destinationUrl: 'https://API.Example.COM:443/hook',
      eventId: 'evt_1',
      eventType: 'test',
      payloadJson: '{}',
    });

    expect(fetchMock).toHaveBeenCalledWith(
      'https://api.example.com/hook',
      expect.objectContaining({ redirect: 'manual' }),
    );
  });

  it('prevents fetch for invalid persisted destinations and does not follow 3xx redirects', async () => {
    const fetchMock = vi.fn(async () => new Response(null, { status: 302 }));
    const service = new DeliveryService(fetchMock as unknown as typeof fetch);

    const blockedRes = await service.deliver({
      jobId: 'job_1',
      attemptId: 'att_1',
      destinationUrl: 'https://[::ffff:127.0.0.1]/hook',
      eventId: 'evt_1',
      eventType: 'test',
      payloadJson: '{}',
    });
    expect(blockedRes.attemptStatus).toBe('failed');
    expect(blockedRes.retryable).toBe(false);
    expect(fetchMock).not.toHaveBeenCalled();

    const redirectRes = await service.deliver({
      jobId: 'job_2',
      attemptId: 'att_2',
      destinationUrl: 'https://example.com/hook',
      eventId: 'evt_2',
      eventType: 'test',
      payloadJson: '{}',
    });
    expect(redirectRes.attemptStatus).toBe('failed');
    expect(redirectRes.retryable).toBe(false);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});
