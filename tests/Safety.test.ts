import http from 'node:http';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { BulkRequestError, CrateDBClient } from '../src/CrateDBClient';
import { Serializer } from '../src/Serializer';
import { StatementGenerator } from '../src/StatementGenerator';

const servers: http.Server[] = [];

async function clientFor(handler: http.RequestListener, config = {}): Promise<CrateDBClient> {
  const server = http.createServer(handler);
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('Expected a TCP listener');
  return new CrateDBClient({
    host: '127.0.0.1',
    port: address.port,
    compression: { request: 'none' },
    ...config,
  });
}

afterEach(async () => {
  await Promise.all(
    servers.splice(0).map(async (server) => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    })
  );
});

describe('production failure paths', () => {
  it('does not impose a response size cap by default', async () => {
    const client = await clientFor((_req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ rows: [['x'.repeat(100)]], cols: ['x'], rowcount: 1 }));
    });
    expect(client.getConfig().maxResponseBytes).toBeNull();
    const response = await client.execute('SELECT 1');
    expect(response.rows[0]).toEqual(['x'.repeat(100)]);
  });
  it('uses URL credentials and port, with explicit options taking precedence', () => {
    const fromUrl = new CrateDBClient({ connectionString: 'https://alice:secret@example.invalid:8443/' });
    expect(fromUrl.getConfig()).toMatchObject({ user: 'alice', password: 'secret', port: 8443, ssl: true });

    const overridden = new CrateDBClient({
      connectionString: 'https://alice:secret@example.invalid:8443/',
      user: 'bob',
      port: 9443,
    });
    expect(overridden.getConfig()).toMatchObject({ user: 'bob', password: 'secret', port: 9443 });
    expect(new CrateDBClient({ connectionString: 'https://example.invalid/' }).getConfig().port).toBe(443);
  });

  it('escapes identifiers and partition values in generated SQL', () => {
    expect(StatementGenerator.dropTable('a"b')).toBe('DROP TABLE IF EXISTS "a""b";');
    expect(StatementGenerator.insert('t', ['a"b'], ['a"b'])).toBe(
      'INSERT INTO "t" ("a""b") VALUES (?) ON CONFLICT DO NOTHING;'
    );
    expect(StatementGenerator.optimize('t', undefined, { 'a"b': "x'y" })).toBe(
      'OPTIMIZE TABLE "t" PARTITION ("a""b"=\'x\'\'y\');'
    );
    expect(() => StatementGenerator.dropTable('a..b')).toThrow('SQL identifier');
    expect(() => StatementGenerator.optimize('t', { injected: 1 } as never)).toThrow('Invalid optimize option');
    expect(() => StatementGenerator.optimize('t', { flush: 1 } as never)).toThrow('Invalid optimize option');
    expect(() => StatementGenerator.createTable('t', { x: { type: 'INTEGER' } }, { numberOfShards: 0 })).toThrow(
      'numberOfShards'
    );
    expect(() => StatementGenerator.insert('t', [], null)).toThrow('at least one column');
  });

  it('preserves negative bigint values outside the safe integer range', () => {
    const result = Serializer.deserialize('{"col_types":[10],"rows":[[-9007199254740993]]}', {
      long: 'bigint',
      date: 'number',
      timestamp: 'number',
    });
    expect(result.rows).toEqual([[-9007199254740993n]]);
  });

  it('throws a structured error for partial bulk failures', async () => {
    const client = new CrateDBClient();
    const response = {
      results: [{ rowcount: 1 }, { rowcount: -2, error: { code: 4091, message: 'conflict' } }],
      duration: 1,
      durations: { request: 1 },
      sizes: { request: 1, response: 1 },
    };
    vi.spyOn(client, '_makeRequest').mockResolvedValue(response);
    await expect(client.executeMany('INSERT INTO t VALUES (?)', [[1], [2]])).rejects.toMatchObject({
      name: 'BulkRequestError',
      failedIndices: [1],
      response: expect.objectContaining(response),
    } satisfies Partial<BulkRequestError>);
    const partial = await client.executeMany('INSERT INTO t VALUES (?)', [[1], [2]], {
      allowPartialSuccess: true,
    });
    expect(partial.bulk_errors).toEqual([1]);
  });

  it('keeps object-mode column names as own properties', async () => {
    const client = new CrateDBClient();
    vi.spyOn(client, '_makeRequest').mockResolvedValue({
      cols: ['__proto__'],
      rows: [['value']],
      durations: { request: 1 },
      sizes: { request: 1, response: 1 },
    });
    const response = await client.execute('SELECT 1', undefined, { rowMode: 'object' });
    expect(Object.hasOwn(response.rows[0], '__proto__')).toBe(true);
    expect((response.rows[0] as Record<string, unknown>)['__proto__']).toBe('value');
  });

  it('preserves the original error when a stream cannot open', async () => {
    const client = new CrateDBClient();
    vi.spyOn(client, 'execute').mockRejectedValue(new Error('original connection failure'));
    const read = async () => {
      for await (const row of client.streamQuery('SELECT 1')) {
        expect(row).toBeUndefined();
      }
    };
    await expect(read()).rejects.toThrow('original connection failure');
  });

  it('times out a stalled HTTP request', async () => {
    const client = await clientFor(() => {}, { timeoutMs: 30 });
    await expect(client.execute('SELECT 1')).rejects.toThrow('timed out');
  });

  it('limits the HTTP response size', async () => {
    const client = await clientFor(
      (_req, res) => {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ rows: [['x'.repeat(100)]], cols: ['x'], rowcount: 1 }));
      },
      { maxResponseBytes: 64 }
    );
    await expect(client.execute('SELECT 1')).rejects.toThrow('exceeded');
  });

  it('rejects an interrupted HTTP response', async () => {
    const client = await clientFor((_req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.write('{"rows":');
      res.destroy();
    });
    await expect(client.execute('SELECT 1')).rejects.toThrow();
  });
});
