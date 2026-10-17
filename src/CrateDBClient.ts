'use strict';
import http, { AgentOptions } from 'http';
import https from 'https';
import { URL } from 'url';
import { Cursor } from './Cursor.js';
import { Serializer } from './Serializer.js';
import {
  CrateDBConfig,
  CrateDBClientOptions,
  CrateDBBaseResponse,
  CrateDBResponse,
  CrateDBBulkResponse,
  CrateDBRecord,
  CrateDBErrorResponse,
  OptimizeOptions,
  ColumnDefinition,
  TableOptions,
  QueryConfig,
  BulkOptions,
} from './interfaces';
import { BulkRequestError, CrateDBError, DeserializationError, RequestError } from './utils/Error.js';
import { StatementGenerator } from './StatementGenerator.js';
import zlib from 'zlib';
import { promisify } from 'util';

// Configuration options with CrateDB-specific environment variables
const defaultConfig: CrateDBConfig = {
  user: process.env.CRATEDB_USER || 'crate',
  password: process.env.CRATEDB_PASSWORD || '',
  jwt: null, // JWT token for Bearer authentication
  host: process.env.CRATEDB_HOST || 'localhost',
  port: process.env.CRATEDB_PORT ? parseInt(process.env.CRATEDB_PORT, 10) : 4200, // Default CrateDB port
  connectionString: null,
  ssl: false,
  defaultSchema: process.env.CRATEDB_DEFAULT_SCHEMA || null, // Default schema for queries
  keepAlive: true, // Enable persistent connections by default
  maxConnections: 20,
  timeoutMs: 60000,
  maxResponseBytes: null,
  deserialization: {
    long: 'number',
    timestamp: 'date',
    date: 'date',
  },
  rowMode: 'array',
  compression: {
    request: 'gzip',
    response: 'none',
  },
};

export class CrateDBClient {
  private cfg: CrateDBConfig;
  private httpAgent: http.Agent | https.Agent;
  private protocol: 'http' | 'https';
  private httpOptions: http.RequestOptions;

  constructor(config: CrateDBClientOptions = {}) {
    let urlConfig: Partial<CrateDBConfig> = {};
    if (config.connectionString) {
      const parsed = new URL(config.connectionString);
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
        throw new Error('connectionString must use http or https');
      }
      if (parsed.pathname !== '/' || parsed.search || parsed.hash) {
        throw new Error('connectionString must not contain a path, query, or fragment');
      }
      urlConfig = {
        host: parsed.hostname,
        port: parsed.port ? Number(parsed.port) : parsed.protocol === 'https:' ? 443 : 80,
        ssl: parsed.protocol === 'https:',
        ...(parsed.username ? { user: decodeURIComponent(parsed.username) } : {}),
        ...(parsed.password ? { password: decodeURIComponent(parsed.password) } : {}),
      };
    }
    const cfg: CrateDBConfig = {
      ...defaultConfig,
      ...urlConfig,
      ...config,
      deserialization: { ...defaultConfig.deserialization, ...config.deserialization },
      compression: { ...defaultConfig.compression, ...config.compression },
    };
    if (!cfg.host || !Number.isInteger(cfg.port) || cfg.port < 1 || cfg.port > 65535) {
      throw new Error('Invalid CrateDB host or port');
    }
    if (!Number.isSafeInteger(cfg.timeoutMs) || cfg.timeoutMs < 1) {
      throw new Error('timeoutMs must be a positive integer');
    }
    if (cfg.maxResponseBytes !== null && (!Number.isSafeInteger(cfg.maxResponseBytes) || cfg.maxResponseBytes < 1)) {
      throw new Error('maxResponseBytes must be a positive integer or null');
    }
    if (!Number.isSafeInteger(cfg.maxConnections) || cfg.maxConnections < 1) {
      throw new Error('maxConnections must be a positive integer');
    }
    if (!['array', 'object'].includes(cfg.rowMode ?? 'array')) {
      throw new Error('rowMode must be array or object');
    }
    if (!['gzip', 'none'].includes(cfg.compression.request) || !['gzip', 'none'].includes(cfg.compression.response)) {
      throw new Error('Invalid compression option');
    }

    // Set up HTTP(S) agent options based on configuration
    const agentOptions: AgentOptions = {
      keepAlive: cfg.keepAlive,
      maxSockets: cfg.maxConnections,
      maxFreeSockets: cfg.maxConnections,
      scheduling: 'fifo',
    };

    this.cfg = cfg;
    this.httpAgent = cfg.ssl ? new https.Agent(agentOptions) : new http.Agent(agentOptions);
    this.protocol = cfg.ssl ? 'https' : 'http';

    // Determine authentication header: use JWT if available, else basic auth
    let authHeader = {};
    if (cfg.jwt) {
      authHeader = { Authorization: `Bearer ${cfg.jwt}` };
    } else if (cfg.user && cfg.password) {
      authHeader = {
        Authorization: `Basic ${Buffer.from(`${cfg.user}:${cfg.password}`).toString('base64')}`,
      };
    }

    const additionalHeaders: Record<string, string> = {};

    if (cfg.compression.request == 'gzip') {
      additionalHeaders['Content-Encoding'] = 'gzip';
    }
    if (cfg.compression.response == 'gzip') {
      additionalHeaders['Accept-Encoding'] = 'gzip';
    }

    this.httpOptions = {
      hostname: cfg.host,
      port: cfg.port,
      path: '/_sql?types',
      method: 'POST',
      headers: {
        Connection: 'keep-alive',
        'Content-Type': 'application/json',
        Accept: 'application/json',
        ...authHeader,
        ...additionalHeaders,
        ...(cfg.defaultSchema ? { 'Default-Schema': cfg.defaultSchema } : {}),
      },
      auth: cfg.jwt ? undefined : cfg.user && cfg.password ? `${cfg.user}:${cfg.password}` : undefined,
      agent: this.httpAgent,
    };
  }

  createCursor(sql: string): Cursor {
    return new Cursor(this, sql);
  }

  async *streamQuery(sql: string, batchSize: number = 100): AsyncGenerator<CrateDBRecord, void, unknown> {
    if (!Number.isSafeInteger(batchSize) || batchSize < 1) {
      throw new RangeError('batchSize must be a positive integer');
    }
    const cursor = this.createCursor(sql);
    let primaryError: unknown;
    try {
      await cursor.open();
      yield* cursor.iterate(batchSize);
    } catch (error) {
      primaryError = error;
      throw error;
    } finally {
      if (cursor.isOpen) {
        try {
          await cursor.close();
        } catch (error) {
          // A cleanup error is reported only when it cannot hide the query error.
          // eslint-disable-next-line no-unsafe-finally
          if (primaryError === undefined) throw error;
        }
      }
    }
  }

  async execute(stmt: string, args?: unknown[], config?: QueryConfig): Promise<CrateDBResponse> {
    const startRequestTime = Date.now();
    const payload = args ? { stmt, args } : { stmt };
    let body: string;
    try {
      body = Serializer.serialize(payload);
    } catch (serializationError: unknown) {
      const msg = serializationError instanceof Error ? serializationError.message : String(serializationError);
      throw new RequestError(`Serialization failed: ${msg}`);
    }

    const options = {
      ...this.httpOptions,
      ...config?.httpOptions,
      timeoutMs: config?.timeoutMs,
      body,
    };

    try {
      const response = await this._makeRequest(options);
      const transformedResponse = this._transformResponse(response, config?.rowMode ?? this.cfg.rowMode);
      return this._addDurations(startRequestTime, transformedResponse) as CrateDBResponse;
    } catch (error: unknown) {
      if (error instanceof CrateDBError || error instanceof DeserializationError) {
        throw error;
      } else if (error instanceof Error) {
        throw new RequestError(`CrateDB request failed: ${error.message}`, { cause: error });
      }
      throw new RequestError('CrateDB request failed with an unknown error');
    }
  }

  async executeMany(stmt: string, bulk_args: unknown[][], bulkOptions: BulkOptions = {}): Promise<CrateDBBulkResponse> {
    const startRequestTime = Date.now();
    let body: string;
    try {
      body = Serializer.serialize({ stmt, bulk_args });
    } catch (serializationError: unknown) {
      const msg = serializationError instanceof Error ? serializationError.message : String(serializationError);
      throw new RequestError(`Serialization failed: ${msg}`);
    }

    const options = { ...this.httpOptions, body };

    try {
      const response = await this._makeRequest(options);
      const res = this._addDurations(startRequestTime, response) as CrateDBBulkResponse;
      // Mark bulk errors for each result where rowcount is -2
      res.bulk_errors = (res.results || [])
        .map((result, i) => (result.rowcount === -2 ? i : null))
        .filter((i) => i !== null);
      if (res.bulk_errors.length && !bulkOptions.allowPartialSuccess) {
        throw new BulkRequestError(res.bulk_errors, res);
      }
      return res;
    } catch (error: unknown) {
      if (error instanceof CrateDBError || error instanceof DeserializationError || error instanceof BulkRequestError) {
        throw error;
      } else if (error instanceof Error) {
        throw new RequestError(`CrateDB bulk request failed: ${error.message}`, { cause: error });
      }
      throw new RequestError('CrateDB bulk request failed with an unknown error');
    }
  }

  /**
   * Inserts a single row into a specified table with optional primary key conflict resolution.
   *
   * If primaryKeys are provided, conflicts will be handled by updating the non-primary key
   * fields of the conflicting row. If no primaryKeys are provided, conflicting rows will be skipped.
   *
   * @param {string} tableName - The name of the table to insert the row into.
   * @param {Record<string, unknown>} obj - An object representing the row to insert.
   * @param {string[] | null} [primaryKeys=null] - Array of column names to use as primary keys for conflict resolution.
   * @returns {Promise<CrateDBResponse>} A promise resolving to the response from CrateDB.
   * @throws {Error} If the input parameters are invalid.
   */
  async insert(
    tableName: string,
    obj: Record<string, unknown>,
    primaryKeys: string[] | null = null
  ): Promise<CrateDBResponse> {
    // Validate inputs
    if (!tableName || typeof tableName !== 'string') {
      throw new Error('tableName must be a valid string');
    }
    if (!obj || typeof obj !== 'object' || Array.isArray(obj)) {
      throw new Error('obj must be a valid non-array object');
    }
    if (primaryKeys && !Array.isArray(primaryKeys)) {
      throw new Error('primaryKeys must be an array or null');
    }

    const keys = Object.keys(obj);
    const query = StatementGenerator.insert(tableName, keys, primaryKeys);
    const args = Object.values(obj);

    // Execute the query
    return this.execute(query, args);
  }

  /**
   * Inserts multiple rows into a table with optional primary key conflict resolution.
   *
   * If primaryKeys are provided, conflicts will be handled by updating the non-primary key
   * fields of conflicting rows. If no primaryKeys are provided, conflicting rows will be skipped.
   * The method automatically handles varying column sets across the input objects.
   *
   * @param {string} tableName - The name of the table to insert rows into.
   * @param {Record<string, unknown>[]} objectArray - Array of objects representing rows to insert.
   * @param {string[] | null} [primaryKeys=null] - Array of column names to use as primary keys for conflict resolution.
   * @returns {Promise<CrateDBBulkResponse>} A promise resolving to the bulk operation response from CrateDB.
   * @throws {Error} If the input parameters are invalid or if the operation fails.
   */
  async insertMany(
    tableName: string,
    objectArray: Record<string, unknown>[],
    primaryKeys: string[] | null = null,
    options: BulkOptions = {}
  ): Promise<CrateDBBulkResponse> {
    const startInsertMany = Date.now();
    // Validate inputs
    if (!tableName || typeof tableName !== 'string') {
      throw new Error('tableName must be a valid string.');
    }
    if (!Array.isArray(objectArray) || objectArray.length === 0) {
      throw new Error('insertMany requires a non-empty array of objects.');
    }
    if (primaryKeys && !Array.isArray(primaryKeys)) {
      throw new Error('primaryKeys must be an array or null.');
    }

    // Extract unique keys from all objects
    const uniqueKeys = Array.from(
      objectArray.reduce((keys: Set<string>, obj: Record<string, unknown>) => {
        Object.keys(obj).forEach((key) => keys.add(key));
        return keys;
      }, new Set<string>())
    );

    // Generate bulk arguments
    const bulkArgs = objectArray.map((obj) =>
      uniqueKeys.map((key) => (Object.prototype.hasOwnProperty.call(obj, key) ? obj[key] : null))
    );

    const query = StatementGenerator.insert(tableName, uniqueKeys, primaryKeys);

    // Execute the query with bulk arguments
    const response = await this.executeMany(query, bulkArgs, options);
    const elapsedTime = Date.now() - startInsertMany;
    response.durations.preparation = elapsedTime - response.durations.request - (response.durations.cratedb ?? 0);

    return response;
  }

  /**
   * Drops a table if it exists in CrateDB.
   *
   * Constructs and executes a `DROP TABLE IF EXISTS` SQL statement.
   *
   * @param {string} tableName - The name of the table to drop.
   * @returns {Promise<CrateDBResponse>} A promise resolving to the response from CrateDB.
   */
  async drop(tableName: string): Promise<CrateDBResponse> {
    const query = StatementGenerator.dropTable(tableName);
    return this.execute(query);
  }

  async createTable(
    tableName: string,
    schema: Record<string, ColumnDefinition>,
    options?: TableOptions
  ): Promise<CrateDBResponse> {
    const query = StatementGenerator.createTable(tableName, schema, options);
    return this.execute(query);
  }

  /**
   * Refreshes a given table by refreshing it in CrateDB.
   *
   * The `REFRESH TABLE` command makes recently committed changes available for querying
   * without waiting for automatic refresh intervals.
   *
   * @param {string} tableName - The name of the table to refresh.
   * @returns {Promise<CrateDBResponse>} A promise resolving to the response from CrateDB.
   */
  async refresh(tableName: string): Promise<CrateDBResponse> {
    const query = StatementGenerator.refresh(tableName);
    return this.execute(query);
  }

  /**
   * Optimizes a given table or specific partitions in CrateDB by merging table segments.
   *
   * The `OPTIMIZE TABLE` command reduces the number of segments in a table, improving
   * query performance and reducing storage overhead. It supports optimizing the entire table
   * or specific partitions and allows additional optimization parameters.
   *
   * @param {string} tableName - The name of the table to optimize.
   * @param {OptimizeOptions} [options] - Optional parameters for table optimization.
   * @param {Record<string, string | number>} [partitions] - Optional key-value pairs specifying partition columns and values.
   * @returns {Promise<CrateDBResponse>} A promise resolving to the response from CrateDB.
   */
  async optimize(
    tableName: string,
    options?: OptimizeOptions,
    partitions?: Record<string, string | number>
  ): Promise<CrateDBResponse> {
    const query = StatementGenerator.optimize(tableName, options, partitions);
    return this.execute(query);
  }

  /**
   * Retrieves the primary key columns for a given table.
   *
   * Queries the information_schema to get the primary key columns
   * of the specified table in their defined order.
   *
   * @param {string} tableName - The name of the table to get primary keys for.
   * @returns {Promise<string[]>} A promise resolving to an array of primary key column names.
   * @throws {Error} If the table doesn't exist or if there's an error retrieving the information.
   */
  async getPrimaryKeys(tableName: string): Promise<string[]> {
    if (!tableName || typeof tableName !== 'string') {
      throw new Error('tableName must be a valid string');
    }

    // Split schema and table name
    const [schema = 'doc', table] = tableName.split('.');
    const actualTable = table || schema;
    const actualSchema = table ? schema : 'doc';

    const query = StatementGenerator.getPrimaryKeys();
    const response = await this.execute(query, [actualSchema, actualTable], { rowMode: 'array' });

    if (!response.rows || response.rows.length === 0) {
      return [];
    }

    return response.rows.map((row) => (row as unknown[])[0] as string);
  }

  private _addDurations(startRequestTime: number, response: CrateDBBaseResponse): CrateDBBaseResponse {
    const totalTime = Date.now() - startRequestTime;
    const cratedb = typeof response.duration === 'number' ? response.duration : 0;

    response.durations = {
      ...response.durations, // preserves encoding, request, deserialization from _makeRequest
      total: totalTime,
      cratedb,
    };

    return response;
  }

  async _makeRequest(
    options: http.RequestOptions & { body?: string | Buffer; timeoutMs?: number }
  ): Promise<CrateDBBaseResponse> {
    const { body, timeoutMs: timeoutOverride, ...requestOptions } = options;
    const timeoutMs = timeoutOverride ?? this.cfg.timeoutMs;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1) {
      throw new Error('timeoutMs must be a positive integer');
    }
    let requestBody = body;
    const headers = { ...options.headers };
    const requestBodySize = requestBody ? Buffer.byteLength(requestBody) : 0;
    let encodedSize = requestBodySize;
    let encodingDuration = 0;

    // Compress the request body if needed.
    if (this.cfg.compression.request === 'gzip' && requestBody) {
      const startEncodingTime = Date.now();
      requestBody = await promisify(zlib.gzip)(requestBody);
      encodingDuration = Date.now() - startEncodingTime;
      encodedSize = Buffer.byteLength(requestBody);
    }

    // Wrap the HTTP request in a promise.
    const startRequestTime = Date.now();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const { response, data } = await new Promise<{
      response: http.IncomingMessage;
      data: Buffer[];
    }>((resolve, reject) => {
      const protocolHandler = this.protocol === 'https' ? https : http;
      const req = protocolHandler.request({ ...requestOptions, headers }, (response) => {
        const data: Buffer[] = [];
        let responseBytes = 0;
        response.on('data', (chunk: Buffer) => {
          responseBytes += chunk.length;
          if (this.cfg.maxResponseBytes !== null && responseBytes > this.cfg.maxResponseBytes) {
            const error = new Error(`CrateDB response exceeded ${this.cfg.maxResponseBytes} bytes`);
            reject(error);
            response.destroy(error);
            return;
          }
          data.push(chunk);
        });
        response.on('end', () => resolve({ response, data }));
        response.on('error', reject);
        response.on('aborted', () => reject(new Error('CrateDB response was aborted')));
        response.on('close', () => {
          if (!response.complete) reject(new Error('CrateDB response closed before completion'));
        });
      });
      req.on('error', reject);
      timer = setTimeout(() => req.destroy(new Error(`CrateDB request timed out after ${timeoutMs}ms`)), timeoutMs);
      req.end(requestBody);
    }).finally(() => clearTimeout(timer));

    const requestDuration = Date.now() - startRequestTime;
    let rawResponse = Buffer.concat(data);
    const responseBodySize = rawResponse.length;

    // Decompress the response if gzip encoded.
    if (response.headers['content-encoding'] === 'gzip') {
      try {
        rawResponse = await promisify(zlib.gunzip)(
          rawResponse,
          this.cfg.maxResponseBytes === null ? {} : { maxOutputLength: this.cfg.maxResponseBytes }
        );
      } catch (error) {
        if (error instanceof Error) {
          throw new Error(`Failed to decompress response: ${error.message}`, { cause: error });
        } else {
          throw new Error(`Failed to decompress response: ${String(error)}`, { cause: error });
        }
      }
    }

    // Deserialize the response.
    const startDeserializationTime = Date.now();
    let parsedResponse;
    try {
      parsedResponse = Serializer.deserialize(rawResponse.toString(), this.cfg.deserialization);
    } catch (err) {
      if (err instanceof Error) {
        throw new Error(`Failed to parse response: ${err.message}`, {
          cause: err,
        });
      } else {
        throw new Error(`Failed to parse response: ${String(err)}`, {
          cause: err,
        });
      }
    }
    const deserializationDuration = Date.now() - startDeserializationTime;

    if (response.statusCode === 200) {
      return {
        ...parsedResponse,
        sizes: {
          response: responseBodySize,
          request: encodedSize,
          requestUncompressed: requestBodySize,
        },
        durations: {
          encoding: encodingDuration,
          request: requestDuration,
          deserialization: deserializationDuration,
        },
      };
    } else {
      if (parsedResponse.error) {
        throw CrateDBError.fromResponse(parsedResponse as CrateDBErrorResponse, response.statusCode);
      }
      throw new Error(`CrateDB returned HTTP ${response.statusCode} without an error body`);
    }
  }

  protected _transformResponse(
    response: CrateDBBaseResponse,
    rowMode: 'array' | 'object' = 'object'
  ): CrateDBBaseResponse {
    // Return early if not transforming to object mode
    if (rowMode !== 'object') {
      return response;
    }

    // Create a shallow copy of the response
    const transformedResponse = { ...response };

    // Only transform if we have both rows and column names
    if (Array.isArray(transformedResponse.rows) && Array.isArray(transformedResponse.cols)) {
      transformedResponse.rows = transformedResponse.rows.map((row) => {
        // Skip transformation if row is null or not an array
        if (!Array.isArray(row)) {
          return row;
        }

        const obj: Record<string, unknown> = {};
        transformedResponse.cols?.forEach((col, index) => {
          // Only set property if column name is a string
          if (typeof col === 'string') {
            // Preserve null/undefined values
            Object.defineProperty(obj, col, {
              value: row[index],
              enumerable: true,
              writable: true,
              configurable: true,
            });
          }
        });
        return obj;
      });
    }

    return transformedResponse;
  }

  public getConfig(): Readonly<CrateDBConfig> {
    return {
      ...this.cfg,
      deserialization: { ...this.cfg.deserialization },
      compression: { ...this.cfg.compression },
    };
  }
  public getHttpOptions(): Readonly<http.RequestOptions> {
    return { ...this.httpOptions, headers: { ...this.httpOptions.headers } };
  }

  public close(): void {
    this.httpAgent.destroy();
  }
}

export { BulkRequestError, CrateDBError, DeserializationError, RequestError } from './utils/Error.js';
export type {
  BulkOptions,
  CrateDBBulkResponse,
  CrateDBClientOptions,
  CrateDBConfig,
  CrateDBRecord,
  CrateDBResponse,
  QueryConfig,
} from './interfaces.js';
