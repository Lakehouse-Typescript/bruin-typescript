import { lstatSync, statSync } from 'node:fs'
import { readdir, readFile } from 'node:fs/promises'
import { basename, dirname, extname, join, relative, resolve, sep } from 'node:path'
import { LineCounter, parseDocument } from 'yaml'
import type { AssetInput, PipelineInput, Variables } from './types.js'

const pipelineFiles = ['pipeline.yml', 'pipeline.yaml']
const scripts = new Map([
  ['.py', 'python'],
  ['.r', 'r'],
  ['.js', 'javascript'],
  ['.mjs', 'javascript'],
  ['.cjs', 'javascript'],
  ['.ts', 'typescript'],
  ['.mts', 'typescript'],
  ['.cts', 'typescript'],
  ['.sh', 'bash'],
])
const yamlAsset = /(?:asset|task)\.ya?ml$/

export function mapping(value: unknown, field: string): asserts value is Variables {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error(`${field} must be a mapping`)
  }
}

export function string(value: unknown, field: string): asserts value is string {
  if (typeof value !== 'string' || !value.trim()) throw new Error(`${field} must be a non-empty string`)
}

// Report positions in the source file without echoing connection credentials.
function yaml(text: string, file: string): Variables {
  const lines = new LineCounter()
  const doc = parseDocument(text, { lineCounter: lines, prettyErrors: false, merge: true })
  const error = doc.errors[0] ?? doc.warnings[0]
  if (error) {
    const { line, col } = lines.linePos(error.pos[0])
    throw new Error(`${file}:${line}:${col}: ${error.message}`)
  }
  let value: unknown
  try {
    value = doc.toJS({ maxAliasCount: 100 })
  } catch (error) {
    throw new Error(`${file}: ${error instanceof Error ? error.message : String(error)}`)
  }
  mapping(value, file)
  return value
}

function locate(start: string, names: string[]) {
  for (let dir = start; ; dir = dirname(dir)) {
    for (const name of names) {
      const file = join(dir, name)
      if (statSync(file, { throwIfNoEntry: false })?.isFile()) return file
    }
    if (dirname(dir) === dir) return
  }
}

export function locatePipeline(path: string) {
  const absolute = resolve(path)
  const isFile = statSync(absolute).isFile()
  const explicit = isFile && pipelineFiles.includes(basename(absolute))
  const file = explicit ? absolute : locate(isFile ? dirname(absolute) : absolute, pipelineFiles)
  if (!file) throw new Error(`No pipeline.yml or pipeline.yaml found at or above ${absolute}`)
  return { file, root: dirname(file), target: isFile && !explicit ? absolute : undefined }
}

export async function readYaml(file: string) {
  return yaml(await readFile(file, 'utf8'), file)
}

async function* files(dir: string): AsyncGenerator<string> {
  const info = lstatSync(dir, { throwIfNoEntry: false })
  if (!info) return
  if (!info.isDirectory()) throw new Error(`${dir} must be a directory`)
  const entries = await readdir(dir, { withFileTypes: true })
  for (const entry of entries.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))) {
    if (entry.name.startsWith('.') || entry.name === 'node_modules' || entry.name === '__pycache__') continue
    const path = join(dir, entry.name)
    if (entry.isDirectory()) yield* files(path)
    else if (entry.isFile()) yield path
  }
}

export async function readMacros(root: string) {
  const macros: string[] = []
  for await (const file of files(join(root, 'macros'))) {
    if (file.endsWith('.sql')) macros.push(await readFile(file, 'utf8'))
  }
  return macros.join('\n')
}

function inlineHeader(lines: string[], marker: string, file: string) {
  const definition: Variables = Object.create(null)
  const columns = new Map<string, Variables>()
  const body: string[] = []
  const list = (value: string) =>
    value === '[]' || value === '' ? [] : value.split(',').map((item) => item.trim())
  for (const [index, line] of lines.entries()) {
    const content = line.trimStart()
    const comment = content.startsWith(marker) ? content.slice(marker.length).trimStart() : ''
    if (!comment.startsWith('@bruin.')) {
      body.push(line)
      continue
    }
    const match = /^@bruin\.([\w.]+)\s*:\s*(.*)$/.exec(comment)
    if (!match) throw new Error(`${file}:${index + 1}: Invalid inline @bruin declaration`)
    const [, key, raw] = match
    const value = raw.trim()
    const [group, name, field] = key.split('.')
    if (group === 'columns' && name && field) {
      const column = columns.get(name) ?? { name }
      const parsed = field === 'checks' ? list(value) : inlineValue(field, value)
      columns.set(name, { ...column, [field]: parsed })
    } else if (name && (group === 'materialization' || group === 'parameters')) {
      definition[group] = { ...(definition[group] as Variables), [name]: value }
    } else if (key === 'secrets') {
      definition.secrets = list(value).map((pair) => {
        const [key, inject_as] = pair.split(':').map((item) => item.trim())
        return { key, inject_as }
      })
    } else {
      definition[key] = key === 'depends' || key === 'tags' ? list(value) : inlineValue(key, value)
    }
  }
  if (columns.size) definition.columns = [...columns.values()]
  return Object.keys(definition).length ? { definition, body: body.join('\n') } : undefined
}

function inlineValue(key: string, value: string) {
  if (['retries', 'precision', 'scale', 'length'].includes(key) && /^\d+$/.test(value)) return Number(value)
  if (
    [
      'enabled',
      'primary_key',
      'update_on_merge',
      'nullable',
      'refresh_restricted',
      'full_refresh_restricted',
    ].includes(key) &&
    /^(true|false)$/i.test(value)
  )
    return value.toLowerCase() === 'true'
  return value
}

function sourceHeader(source: string, ext: string, file: string) {
  const lines = source.replace(/^\uFEFF/, '').split(/\r?\n/)
  const start = lines.findIndex((line) => line.trim() && !line.startsWith('#!'))
  if (start < 0) return
  const opening = /^(\/\*|"""|'''|"|')\s*@bruin$/.exec(lines[start].trim())
  if (!opening) {
    const marker = ext === '.sql' ? '--' : ['.py', '.r', '.sh'].includes(ext) ? '#' : '//'
    return inlineHeader(lines, marker, file)
  }
  const closing = opening[1] === '/*' ? '*/' : opening[1]
  const end = lines.findIndex(
    (line, i) => i > start && line.trim().replace(/^@bruin\s*/, '@bruin') === '@bruin' + closing,
  )
  if (end < 0) throw new Error(`${file}:${start + 1}: Missing closing @bruin ${closing}`)
  const header = '\n'.repeat(start + 1) + lines.slice(start + 1, end).join('\n')
  return { definition: yaml(header, file), body: lines.slice(end + 1).join('\n') }
}

export async function readAssets(root: string) {
  const assets: AssetInput[] = []
  for (const folder of ['assets', 'tasks']) {
    const dir = join(root, folder)
    for await (const file of files(dir)) {
      const ext = extname(file).toLowerCase()
      const script = scripts.get(ext)
      const standalone = yamlAsset.test(file)
      if (!standalone && !script && ext !== '.sql') continue
      const parsed = standalone
        ? { definition: await readYaml(file), body: '' }
        : sourceHeader(await readFile(file, 'utf8'), ext, file)
      if (!parsed) continue
      const { name, ...definition } = parsed.definition
      const inferred = relative(dir, file)
        .replace(/\.(?:asset|task)\.ya?ml$|\.[^.]+$/, '')
        .split(sep)
        .join('.')
      if (name !== undefined) string(name, `${file}: name`)
      assets.push({
        ...(script && { type: script }),
        ...definition,
        name: name ?? inferred,
        file,
        ...(ext === '.sql' && { sql: parsed.body.trim() }),
      })
    }
  }
  return assets
}

export function databasePath(path: string, root: string, field: string) {
  string(path, field)
  if (path === ':memory:') return path
  return resolve(root, path)
}

export const fileTypes = ['csv', 'json', 'jsonl', 'ndjson', 'parquet']

export function localFile(path: string, root: string, field: string) {
  string(path, field)
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(path)) throw new Error(`${field} requires a local file`)
  return resolve(root, path)
}

export async function readEnvironment(root: string, options: { environment?: string; configFile?: string }) {
  const inline = process.env.BRUIN_CONFIG_FILE_CONTENT
  const override = options.configFile ?? process.env.BRUIN_CONFIG_FILE
  const file = override ? resolve(override) : locate(root, ['.bruin.yml', '.bruin.yaml'])
  if (!file && !inline) {
    if (options.environment && options.environment !== 'default')
      throw new Error(`Unknown environment "${options.environment}" (missing .bruin.yml)`)
    return { environment: 'default', databases: {} }
  }
  const source = inline ? 'BRUIN_CONFIG_FILE_CONTENT' : file!
  const config = inline ? yaml(inline, source) : await readYaml(source)
  const environment = options.environment ?? config.default_environment ?? 'default'
  string(environment, `${source}: environment`)
  mapping(config.environments, `${source}: environments`)
  if (!Object.hasOwn(config.environments, environment))
    throw new Error(`${source}: Unknown environment "${environment}"`)
  const settings = config.environments[environment]
  mapping(settings, `${source}: environments.${environment}`)
  if (settings.schema_prefix || settings.table_prefix)
    throw new Error(
      `${source}: schema_prefix and table_prefix require SQL name rewriting, which is unsupported`,
    )
  const connections = settings.connections ?? {}
  mapping(connections, `${source}: connections`)
  const base = inline ? root : dirname(source)
  const databases = new Map<string, string>()
  const sources: NonNullable<PipelineInput['sources']> = Object.create(null)
  for (const type of ['duckdb', ...fileTypes]) {
    const group = connections[type] ?? []
    if (!Array.isArray(group)) throw new Error(`${source}: connections.${type} must be an array`)
    for (const [index, connection] of group.entries()) {
      const field = `${source}: connections.${type}[${index}]`
      mapping(connection, field)
      string(connection.name, `${field}.name`)
      string(connection.path, `${field}.path`)
      const { name, encoding } = connection
      if (Object.hasOwn(sources, name) || databases.has(name))
        throw new Error(`${field}: Duplicate connection "${name}"`)
      const path = connection.path.replace(/\$\{([A-Za-z_]\w*)\}/g, (_, key: string) => {
        const value = process.env[key]
        if (value === undefined) throw new Error(`${field}.path: missing environment variable ${key}`)
        return value
      })
      if (type === 'duckdb') {
        if (connection.read_only) throw new Error(`${field}: read_only connections are unsupported`)
        databases.set(name, databasePath(path, base, `${field}.path`))
      } else {
        if (encoding !== undefined) string(encoding, `${field}.encoding`)
        sources[name] = { type, path: localFile(path, base, `${field}.path`), encoding }
      }
    }
  }
  return { environment, databases: Object.fromEntries(databases), sources }
}
