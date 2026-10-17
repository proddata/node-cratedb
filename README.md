[![npm version](https://img.shields.io/npm/v/@proddata/node-cratedb.svg)](https://www.npmjs.com/package/@proddata/node-cratedb)
[![Build Status](https://github.com/proddata/node-cratedb/actions/workflows/test.yml/badge.svg)](https://github.com/proddata/node-cratedb/actions)

# CrateDB HTTP API Client for Node.js

This library is a Node.js client derived from `node-crate` for interacting with CrateDB via its **HTTP endpoint**. Unlike libraries such as `node-postgres`, which use the PostgreSQL wire protocol, this client communicates with CrateDB's native HTTP API.

Requires Node.js 24 or 26 and later. The package supports ESM and CommonJS.

## Installation

To install `node-cratedb` using npm:

```bash
npm install @proddata/node-cratedb
```

To use the `CrateDBClient`:

1. Import the `CrateDBClient` class.
2. Instantiate it with your configuration options.
3. Call any of the CRUD and DDL methods provided.

Import and instantiate CrateDBClient:

**ESM (ECMAScript Modules)**

```javascript
import { CrateDBClient } from '@proddata/node-cratedb';

const client = new CrateDBClient();
```

**CommonJS (CJS)**

```javascript
const { CrateDBClient } = require('@proddata/node-cratedb');

const client = new CrateDBClient();
```

For a remote CrateDB Instance:

```javascript
import { CrateDBClient } from '@proddata/node-cratedb';

const client = new CrateDBClient({
  user: 'database-user',
  password: 'secretpassword!!',
  host: 'my.database-server.com',
  port: 4200,
  ssl: true, // Use HTTPS
  keepAlive: true, // Enable persistent connections
  maxConnections: 20, // Limit to 20 concurrent sockets
  timeoutMs: 60000, // Deadline for each HTTP request
  maxResponseBytes: 32 * 1024 * 1024, // Optional response size limit
  defaultSchema: 'my_schema', // Default schema for queries
});
```

You can also use JWT-based authentication. When a jwt is provided, it overrides the basic authentication credentials:

```javascript
import { CrateDBClient } from '@proddata/node-cratedb';

const client = new CrateDBClient({
  host: 'my.database-server.com',
  jwt: 'your.jwt.token.here', // Use JWT for Bearer authentication
  ssl: true,
});
```

### Configuration

The `CrateDBClient` can be configured with either environment variables or directly with an options object. Below are the configuration options, along with their default values.

#### Configuration Options

| Option                 | Type                    | Default Value                                         | Description                                                  |
| ---------------------- | ----------------------- | ----------------------------------------------------- | ------------------------------------------------------------ |
| `user`                 | `string`                | `'crate'` or `process.env.CRATEDB_USER`               | Database user.                                               |
| `password`             | `string` or `null`      | `''` or `process.env.CRATEDB_PASSWORD`                | Database password.                                           |
| `jwt`                  | `string \| null`        | `null`                                                | JWT token for Bearer authentication.                         |
| `host`                 | `string`                | `'localhost'` or `process.env.CRATEDB_HOST`           | Database host.                                               |
| `port`                 | `number`                | `4200` or `process.env.CRATEDB_PORT`                  | Database port.                                               |
| `defaultSchema`        | `string`                | `null` or `process.env.CRATEDB_DEFAULT_SCHEMA`        | Default schema for queries.                                  |
| `connectionString`     | `string`                | `null`                                                | HTTP(S) URL, e.g., `https://user:password@host:port/`. Explicit options override URL values. |
| `ssl`                  | `boolean`              | `false`                                               | Use HTTPS.                                                   |
| `keepAlive`            | `boolean`               | `true`                                                | Enables HTTP keep-alive for persistent connections.          |
| `maxConnections`       | `number`                | `20`                                                  | Limits the maximum number of concurrent connections.         |
| `deserialization`      | `DeserializationConfig` | `{ long: 'number', timestamp: 'date', date: 'date' }` | Controls deserialization behaviour                           |
| `rowMode`              | `'array' \| 'object'`   | `'array'`                                             | Controls the format of returned rows.                        |
| `timeoutMs`            | `number`                | `60000`                                              | Request timeout in milliseconds.                              |
| `maxResponseBytes`     | `number \| null`        | `null`                                               | Optional maximum compressed or decompressed response size in bytes. |
| `compression`          | `object`                | `{ request: 'gzip', response: 'none' }`                | Choose `gzip` or `none` for each direction.                  |

#### Environment Variables

Alternatively, you can set these variables in your environment:

```bash
export CRATEDB_USER=crate
export CRATEDB_PASSWORD=secretpassword
export CRATEDB_HOST=my.database-server.com
export CRATEDB_PORT=4200
export CRATEDB_DEFAULT_SCHEMA=doc
```

#### Request compression

The client supports GZIP compression for requests and response to improve network efficiency.
Request compression is enabled by default for every request. Response compression is disabled.

```typescript
const client = new CrateDBClient({
  compression: {
    request: 'gzip',
    response: 'none',
  },
});
```

---

## Usage

### General Operations

#### execute(sql, args?, config?)

Execute a SQL query with optional parameters and configuration.

```typescript
// Basic query
await client.execute('SELECT * FROM my_table');
// Parameterized query
await client.execute('SELECT * FROM my_table WHERE id = ?', [123]);
// Query with row mode configuration
await client.execute('SELECT * FROM my_table', undefined, { rowMode: 'object' });
```

The `rowMode` configuration determines how rows are returned:

- `'array'` (default): Returns rows as arrays of values
- `'object'`: Returns rows as objects with column names as keys

Example responses:

```typescript
// Basic query
const result = await client.execute('SELECT * FROM my_table');
console.log(result.rows); // [[1, 'Alice', 30], [2, 'Bob', 25]]

// Query with row mode configuration
const objectResult = await client.execute('SELECT * FROM my_table', undefined, { rowMode: 'object' });
console.log(objectResult.rows); // [{id: 1, name: 'Alice', age: 30}, {id: 2, name: 'Bob', age: 25}]
```

#### executeMany(sql, bulk_args, options?)

Execute a raw bulk SQL query.

```js
await client.executeMany('INSERT INTO my_table (name) VALUES (?);', [['Hello'], ['World']]);
```

Individual bulk failures throw `BulkRequestError` with `failedIndices` and the full `response`. Successful rows may already have been written. Pass `{ allowPartialSuccess: true }` as the third argument to inspect `response.bulk_errors` yourself. `insertMany` accepts the same option as its fourth argument.

#### streamQuery(sql, batchSize)

The `streamQuery` method in CrateDBClient wraps the Cursor functionality
for convenient query streaming. This method automatically manages the cursor's
lifecycle.

Streams query results row by row using an async generator. The `batchSize`
determines the number of rows fetched per request (default is `100`).
Each HTTP `FETCH` response is buffered and parsed before its rows are yielded. Use a smaller batch size to reduce memory use; an individual very large row still has to fit in memory. `execute()` buffers the complete result.

```js
for await (const row of client.streamQuery('SELECT * FROM my_table ORDER BY id', 5)) {
  console.log(row); // Process each row individually
}
```

### CRUD Operations

#### insert(tableName, obj, primaryKeys = null)

Insert a new row into a specified table with optional primary key conflict resolution.

- **`tableName`**: The name of the table to insert the row into.
- **`obj`**: An object representing the row to insert.
- **`primaryKeys`**: (Optional) An array of column names to use as primary keys for conflict resolution.

If `primaryKeys` are provided, the method will handle conflicts by updating the non-primary key fields of conflicting rows. If no `primaryKeys` are provided, conflicting rows will be skipped.

```javascript
// Insert a row with primary key conflict resolution
await client.insert('my_table', { id: 1, column1: 'value1', column2: 'value2' }, ['id']);

// Insert a row without conflict resolution
await client.insert('my_table', { id: 1, column1: 'value1', column2: 'value2' });
```

#### insertMany(tableName, objectArray, primaryKeys = null, options?)

Insert multiple rows into a table with optional primary key conflict resolution.

- **`tableName`**: The name of the table to insert rows into.
- **`objectArray`**: An array of objects representing rows to insert.
- **`primaryKeys`**: (Optional) An array of column names to use as primary keys for conflict resolution.

If `primaryKeys` are provided, the method will handle conflicts by updating the non-primary key fields of conflicting rows. If no `primaryKeys` are provided, conflicting rows will be skipped.

```javascript
const bulkData = [
  { id: 1, name: 'Earth', kind: 'Planet', description: 'A beautiful place.' },
  { id: 2, name: 'Mars', kind: 'Planet', description: 'The red planet.' },
  { id: 1, name: 'Earth Updated', kind: 'Planet', description: 'Updated description.' }, // Conflict on id
];

await client.insertMany('my_table', bulkData, ['id']);
// Conflicting row with `id: 1` will be updated instead of skipped.

await client.insertMany('my_table', bulkData);
// Conflicting rows will be skipped as no `primaryKeys` are provided.
```

#### getPrimaryKeys(tableName)

Get the primary key columns for a specified table. Convenient for when you need to know the primary keys of a table before inserting.

```js
// Get primary keys for a table in the default schema
const primaryKeys = await client.getPrimaryKeys('my_table');
console.log(primaryKeys); // ['id']
// Get primary keys for a schema-qualified table
const keys = await client.getPrimaryKeys('my_schema.orders');
console.log(keys); // ['order_id', 'customer_id']
```

#### drop(tableName)

Drop a specified table.

```js
await client.drop('my_table');
```

#### refresh(tableName)

Refresh a specified table.

```js
await client.refresh('my_table');
```

#### createTable(tableName, schema, options?)

Creates a new table with the specified name, schema, and options.

```typescript
// Basic table creation
await client.createTable('users', {
  id: { type: 'INTEGER', primaryKey: true },
  name: { type: 'TEXT', notNull: true },
  age: { type: 'INTEGER' },
  created_at: { type: 'TIMESTAMP', defaultValue: 'CURRENT_TIMESTAMP' },
  metadata: {
    type: 'object',
    mode: 'strict',
    properties: {
      email: { type: 'TEXT' },
      address: {
        type: 'object',
        mode: 'dynamic',
        properties: {
          city: { type: 'TEXT' },
        },
      },
    },
  },
});

// Advanced table creation with options
await client.createTable(
  'metrics',
  {
    timestamp: { type: 'TIMESTAMP', primaryKey: true },
    week: { type: 'TIMESTAMP', defaultValue: "date_trunc('week', timestamp)" },
    sensor_id: { type: 'TEXT' },
    value: { type: 'DOUBLE' },
    location: {
      type: 'object',
      mode: 'strict',
      properties: {
        lat: { type: 'DOUBLE' },
        lon: { type: 'DOUBLE' },
      },
    },
  },
  {
    numberOfShards: 6,
    numberOfReplicas: '2',
    clusteredBy: 'sensor_id',
    partitionedBy: ['week'],
  }
);
```

##### Parameters

- `tableName`: string - Name of the table to create
- `schema`: Record<string, ColumnDefinition> - Object defining the table columns
  - Regular columns:
    - `type`: string - SQL type of the column
    - `primaryKey?`: boolean - Whether this column is part of primary key
    - `notNull?`: boolean - Whether this column can contain NULL values
    - `defaultValue?`: unknown - Default value for the column
    - `generatedAlways?`: string - SQL expression for generated column
  - Object columns:
    - `type`: 'object' - Specifies an object column
    - `mode?`: 'strict' | 'dynamic' | 'ignored' - Object mode (default: no mode)
    - `properties?`: Record<string, ColumnDefinition> - Optional nested column definitions
- `options?`: TableOptions - Additional table configuration
  - `clusteredBy?`: string - Column to use for clustering
  - `partitionedBy?`: string[] - Columns to use for partitioning
  - `numberOfShards?`: number - Number of shards (uses the server default when omitted)
  - `numberOfReplicas?`: string | number - Number of replicas (uses the server default when omitted)

Column `type`, `defaultValue`, and `generatedAlways` contain SQL fragments and must come from trusted application code. Use query parameters for data values.

### Cursor Operations

#### createCursor(sql)

Create a cursor to fetch large datasets efficiently.

```js
const cursor = client.createCursor('SELECT * FROM my_table ORDER BY id');
await cursor.open();

console.log(await cursor.fetchOne()); // Fetch one record
console.log(await cursor.fetchMany(5)); // Fetch 5 records
console.log(await cursor.fetchAll()); // Fetch all remaining records

await cursor.close(); // Close the cursor and commit the transaction
```

#### iterate(batchSize)

Creates an async generator that fetches query results in chunks of size
batchSize (default is 100).

```js
const cursor = client.createCursor('SELECT * FROM my_table ORDER BY id');
await cursor.open();

for await (const row of cursor.iterate(5)) {
  console.log(row); // Process each row individually
}

await cursor.close();
```

## Serialization and Deserialization

The client handles serialization and deserialization of various data types,
including `BigInt`, `Date`, and timestamps, ensuring precision and compatibility
between JavaScript and CrateDB.

- **Serialization**

  - Data types such as `BigInt`, `Date`, `Set`, and `Map` are serialized into
    compatible JSON representations without loss of precision.

- **Deserialization**
  - The client supports configurable deserialization for specific CrateDB data
    types, including `LONG`, `DATE`, `TIMESTAMP`, and `TIMESTAMPTZ`.
  - By default, when type information is available in the result set, values are
    automatically converted to the appropriate JavaScript types.
  - With `deserialization.long: 'bigint'`, integer values exceeding
    `Number.MAX_SAFE_INTEGER` are converted to `BigInt`, even when explicit type information is unavailable.

Deserialization behavior can be controlled through the client configuration:

```typescript
export type DeserializationConfig = {
  long: 'bigint' | 'number';
  timestamp: 'date' | 'number';
  date: 'date' | 'number';
};
```

## Duration Metrics

The client collects several duration metrics for each request to help diagnose performance:

- **encoding**: Time spent compressing the request payload. If compression is disabled, this value is `0`.
- **request**: Time elapsed from sending the request until the response is received.
- **deserialization**: Time taken to parse and deserialize the response.
- **total**: Overall time from initiating the request until the response is fully processed.
- **cratedb**: Execution time reported by CrateDB.

These metrics are available via the `durations` property in the response object returned by methods such as `execute` and `executeMany`.

## License

MIT License. Feel free to use and modify this library as per the terms of the license.
