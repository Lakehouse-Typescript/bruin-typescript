/** Quote each part of a qualified relation independently. Column names may themselves contain dots. */
export function identifier(name: string): string {
  if (typeof name !== 'string' || !name.trim() || name.includes('\0')) {
    throw new Error('Expected a non-empty SQL identifier')
  }
  return '"' + name.replaceAll('"', '""') + '"'
}

export function relation(name: string): string {
  const parts = name.split('.')
  if (parts.length > 3) throw new Error(`Invalid DuckDB relation name: ${name}`)
  return parts.map(identifier).join('.')
}

export function literal(value: string): string {
  if (value.includes('\0')) throw new Error('SQL literals cannot contain NUL')
  return "'" + value.replaceAll("'", "''") + "'"
}

export function body(sql: string): string {
  // A closing semicolon can be followed by SQL comments. Leave semicolons in strings alone.
  return sql
    .trim()
    .replace(/;(?:\s|--[^\n]*(?=\n|$)|\/\*(?:[^*]|\*(?!\/))*\*\/)*$/, '')
    .trimEnd()
}

export function sqlScript(statements: string[]): string {
  return statements
    .map((statement) => {
      const text = body(statement)
      return text + (/--[^\n]*$/.test(text) ? '\n;' : ';')
    })
    .join('\n')
}
