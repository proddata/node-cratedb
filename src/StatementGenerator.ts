import { OptimizeOptions, BaseColumnDefinition, ColumnDefinition, TableOptions } from './interfaces';
import { Serializer } from './Serializer.js';

export class StatementGenerator {
  public static createTable(
    tableName: string,
    schema: Record<string, ColumnDefinition>,
    options?: TableOptions
  ): string {
    // Validate column definitions
    Object.entries(schema).forEach(([col, definition]) => {
      if ('type' in definition && definition.type !== 'object') {
        if (
          (definition as BaseColumnDefinition).defaultValue !== undefined &&
          (definition as BaseColumnDefinition).generatedAlways
        ) {
          throw new Error(`Column "${col}" cannot have both DEFAULT and GENERATED ALWAYS values`);
        }
      }
    });

    // Build column definitions
    const columns = Object.entries(schema)
      .map(([col, definition]) => this.buildColumnDefinition(col, definition))
      .join(', ');

    // Build primary key clause if any
    const primaryKeys = Object.keys(schema)
      .filter((col) => (schema[col] as BaseColumnDefinition).primaryKey)
      .map((col) => this.quoteIdentifierPart(col))
      .join(', ');
    const primaryKeyClause = primaryKeys ? `, PRIMARY KEY(${primaryKeys})` : '';

    // Start query construction
    let query = `CREATE TABLE ${this.quoteIdentifier(tableName)} (${columns}${primaryKeyClause})`;

    // Partition clause
    if (options?.partitionedBy?.length) {
      const partitionCols = options.partitionedBy.map((col) => this.quoteIdentifierPart(col)).join(', ');
      query += ` PARTITIONED BY (${partitionCols})`;
    }

    // Cluster clause
    if (options?.numberOfShards !== undefined) this.shardCount(options.numberOfShards);
    if (options?.clusteredBy || options?.numberOfShards !== undefined) {
      if (options.clusteredBy && options.numberOfShards !== undefined) {
        query += ` CLUSTERED BY (${this.quoteIdentifierPart(options.clusteredBy)}) INTO ${this.shardCount(options.numberOfShards)} SHARDS`;
      } else if (options.clusteredBy) {
        query += ` CLUSTERED BY (${this.quoteIdentifierPart(options.clusteredBy)})`;
      } else if (options.numberOfShards !== undefined) {
        query += ` CLUSTERED INTO ${this.shardCount(options.numberOfShards)} SHARDS`;
      }
    }

    // Replicas clause
    if (options?.numberOfReplicas !== undefined) {
      query += ` WITH (number_of_replicas = ${this.quoteString(String(options.numberOfReplicas))})`;
    }

    return query + ';';
  }

  public static dropTable(tableName: string): string {
    return `DROP TABLE IF EXISTS ${this.quoteIdentifier(tableName)};`;
  }

  public static insert(tableName: string, keys: string[], primaryKeys: string[] | null): string {
    if (keys.length === 0) throw new Error('Insert requires at least one column');
    if (primaryKeys?.some((key) => !keys.includes(key))) {
      throw new Error('Primary keys must be included in insert columns');
    }
    const placeholders = keys.map(() => '?').join(', ');
    const columns = keys.map((key) => this.quoteIdentifierPart(key)).join(', ');
    let query = `INSERT INTO ${this.quoteIdentifier(tableName)} (${columns}) VALUES (${placeholders})`;

    if (primaryKeys && primaryKeys.length > 0) {
      const nonPrimaryKeys = keys.filter((key) => !primaryKeys.includes(key));
      const updates = nonPrimaryKeys
        .map((key) => `${this.quoteIdentifierPart(key)} = excluded.${this.quoteIdentifierPart(key)}`)
        .join(', ');
      const pkClause = primaryKeys.map((key) => this.quoteIdentifierPart(key)).join(', ');
      if (!updates) {
        query += ' ON CONFLICT DO NOTHING';
        return query + ';';
      }
      query += ` ON CONFLICT (${pkClause}) DO UPDATE SET ${updates}`;
    } else {
      query += ' ON CONFLICT DO NOTHING';
    }

    return query + ';';
  }

  public static refresh(tableName: string): string {
    return `REFRESH TABLE ${this.quoteIdentifier(tableName)};`;
  }

  public static optimize(
    tableName: string,
    options?: OptimizeOptions,
    partitions?: Record<string, string | number>
  ): string {
    let query = `OPTIMIZE TABLE ${this.quoteIdentifier(tableName)}`;

    // Build options clause
    if (options && Object.keys(options).length > 0) {
      const allowedOptions = new Set(['max_num_segments', 'only_expunge_deletes', 'flush']);
      const optionsClauses = Object.entries(options)
        .map(([key, value]) => {
          if (
            !allowedOptions.has(key) ||
            (key === 'max_num_segments'
              ? !Number.isSafeInteger(value) || (value as number) < 1
              : typeof value !== 'boolean')
          ) {
            throw new Error(`Invalid optimize option: ${key}`);
          }
          return `${key}=${Serializer.serialize(value)}`;
        })
        .join(', ');
      query += ` WITH (${optionsClauses})`;
    }

    // Build partitions clause
    if (partitions && Object.keys(partitions).length > 0) {
      const partitionClauses = Object.entries(partitions)
        .map(([key, value]) => {
          const val = typeof value === 'string' ? this.quoteString(value) : value;
          if (typeof value === 'number' && !Number.isFinite(value)) {
            throw new Error(`Invalid partition value: ${key}`);
          }
          return `${this.quoteIdentifierPart(key)}=${val}`;
        })
        .join(', ');
      query += ` PARTITION (${partitionClauses})`;
    }

    return query + ';';
  }

  public static getPrimaryKeys(): string {
    return `
      SELECT
        column_name
      FROM
        information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kc
        ON kc.table_catalog = tc.table_catalog
        AND kc.table_schema = tc.table_schema
        AND kc.table_name = tc.table_name
        AND kc.constraint_name = tc.constraint_name
      WHERE tc.constraint_type = 'PRIMARY KEY'
      AND tc.table_schema = ?
      AND tc.table_name = ?
      ORDER BY kc.ordinal_position;`;
  }

  private static quoteIdentifier(tableName: string): string {
    return tableName
      .split('.')
      .map((part) => this.quoteIdentifierPart(part))
      .join('.');
  }

  private static quoteIdentifierPart(part: string): string {
    if (typeof part !== 'string' || !part || part.includes('\0')) {
      throw new Error('SQL identifier must be a non-empty string without NUL');
    }
    return `"${part.replaceAll('"', '""')}"`;
  }

  private static quoteString(value: string): string {
    return `'${value.replaceAll("'", "''")}'`;
  }

  private static shardCount(value: number): number {
    if (!Number.isSafeInteger(value) || value < 1) {
      throw new Error('numberOfShards must be a positive integer');
    }
    return value;
  }

  private static _prepareOptions(options: Record<string, unknown>): {
    keys: string[];
    values: string[];
    args: unknown[];
  } {
    const keys = Object.keys(options).map((key) => `"${key}"`);
    const values = keys.map(() => '?');
    const args = Object.values(options);
    return { keys, values, args };
  }

  private static buildColumnDefinition(colName: string, definition: ColumnDefinition): string {
    if ('properties' in definition) {
      // Handle OBJECT type
      const objectMode = definition.mode ? `(${definition.mode.toUpperCase()})` : '';
      const objectProps = Object.entries(definition.properties || {})
        .map(([key, prop]) => this.buildColumnDefinition(key, prop))
        .join(', ');
      return `${this.quoteIdentifierPart(colName)} OBJECT${objectMode} AS (${objectProps})`;
    }
    const baseDefinition = definition as BaseColumnDefinition;
    // Regular column definition
    let colDef = `${this.quoteIdentifierPart(colName)} ${definition.type.toUpperCase()}`;
    if (baseDefinition.notNull) colDef += ' NOT NULL';
    if (baseDefinition.defaultValue !== undefined) colDef += ` DEFAULT ${baseDefinition.defaultValue}`;
    if (baseDefinition.generatedAlways) colDef += ` GENERATED ALWAYS AS (${baseDefinition.generatedAlways})`;
    return colDef;
  }
}
