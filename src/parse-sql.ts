import type { DuckDBConnection } from '@duckdb/node-api'

interface SQLNode {
  type?: string
  query_node?: SQLNode
  table_name?: string
  schema_name?: string
  catalog_name?: string
  cte_map?: { map?: Array<{ key: string; value: SQLNode }> }
}

// DuckDB's parser describes unbound relations, including joins whose inputs do not exist yet.
// Track CTE names per query block so a local alias never adds a pipeline edge.
export function tables(node: unknown, found: Set<string>, scope: Set<string>) {
  if (!node || typeof node !== 'object') return
  const tree = node as SQLNode
  if (tree.type === 'BASE_TABLE' && tree.table_name) {
    const name = [tree.catalog_name, tree.schema_name, tree.table_name]
      .filter(Boolean)
      .join('.')
      .toLowerCase()
    if (!scope.has(name)) found.add(name)
    return
  }
  if (tree.cte_map?.map?.length) {
    scope = new Set(scope)
    for (const { key, value } of tree.cte_map.map) {
      if (value.query_node?.type === 'RECURSIVE_CTE_NODE') scope.add(key.toLowerCase())
      tables(value, found, scope)
      scope.add(key.toLowerCase())
    }
  }
  for (const [key, child] of Object.entries(node)) if (key !== 'cte_map') tables(child, found, scope)
}

export async function parseSQL(
  connection: DuckDBConnection,
  sql: string,
  infer: boolean,
  single = false,
): Promise<Set<string>> {
  const sources = new Set<string>()
  const parsed = await connection.extractStatements(sql)
  if (!parsed.count) throw new Error('Expected a SQL statement')
  if (single && parsed.count !== 1) throw new Error('Expected a single SQL query')
  if (infer) {
    const result = await connection.runAndReadAll(
      'SELECT json_serialize_sql($1, skip_null := true, skip_empty := true)',
      [sql],
    )
    const tree = JSON.parse(String(result.getRowsJS()[0][0]))
    result.closeSync()
    if (!tree.error) tables(tree.statements, sources, new Set())
  }
  return sources
}
