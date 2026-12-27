// Thin synchronous wrapper around the Durable Object SQLite storage API.

export type SqlRow = Record<string, any>;

function bindParams(params: unknown[]): unknown[] {
  return params.map((p) => {
    if (p === undefined) return null;
    if (typeof p === 'boolean') return p ? 1 : 0;
    return p;
  });
}

export class Repo {
  constructor(private readonly sql: SqlStorage) {}

  all<T = SqlRow>(query: string, ...params: unknown[]): T[] {
    return this.sql.exec(query, ...bindParams(params)).toArray() as unknown as T[];
  }

  get<T = SqlRow>(query: string, ...params: unknown[]): T | undefined {
    const rows = this.all<T>(query, ...params);
    return rows[0];
  }

  run(query: string, ...params: unknown[]): void {
    this.sql.exec(query, ...bindParams(params)).toArray();
  }

  exec(query: string, ...params: unknown[]): void {
    this.sql.exec(query, ...bindParams(params));
  }

  get sqlStorage(): SqlStorage {
    return this.sql;
  }
}
