import { lstatSync, readlinkSync, readdirSync, realpathSync, statSync } from 'node:fs'
import { basename, dirname, isAbsolute, join, resolve, sep } from 'node:path'
import type { Pipeline } from './types.js'

// A new log or database may have several missing parent directories. Resolve the existing prefix,
// including symlinks whose targets have yet to be created, before comparing the remaining path.
function canonical(file: string, hops = 0): string {
  let path = isAbsolute(file) ? file : process.cwd() + sep + file
  const rest: string[] = []
  for (;;) {
    const entry = lstatSync(path, { throwIfNoEntry: false })
    if (entry?.isSymbolicLink()) {
      if (hops >= 40) throw new Error(`Too many symbolic links in ${file}`)
      const target = readlinkSync(path)
      const absolute = isAbsolute(target) ? target : dirname(path) + sep + target
      return canonical([absolute, ...rest].join(sep), hops + 1)
    }
    if (entry) return join(realpathSync.native(path), ...rest)
    if (path === dirname(path)) throw new Error(`Cannot resolve file path ${file}`)
    rest.unshift(basename(path))
    path = dirname(path)
  }
}

interface OutputOptions {
  database?: string
  configFile?: string
  executorFile?: string
}

/** Guard state, report and export files before writing or acquiring their locks. */
export function assertOutputPaths(
  pipeline: Pipeline,
  options: OutputOptions,
  outputs: readonly (string | undefined)[],
): void {
  const destinations = new Map<string, string>()
  function check(file: string, inputRole?: string) {
    const path = canonical(file)
    const stat = statSync(path, { bigint: true, throwIfNoEntry: false })
    const keys = [path]
    if (stat?.ino) keys.push(`inode:${stat.dev}:${stat.ino}`)
    for (const key of keys) {
      const previous = destinations.get(key)
      if (previous !== undefined)
        throw new Error(`Output path "${previous}" conflicts with ${inputRole ?? 'another output'} "${file}"`)
      if (inputRole === undefined) destinations.set(key, file)
    }
  }

  for (const file of outputs) {
    if (file === undefined) continue
    if (!file.trim()) throw new Error('Output path must be a non-empty filename')
    check(file)
  }
  if (!destinations.size) return

  for (const path of [options.database, ...Object.values(pipeline.databases)]) {
    if (!path || path === ':memory:') continue
    check(path, 'DuckDB database')
    check(path + '.wal', 'DuckDB write-ahead log')
  }
  for (const source of Object.values(pipeline.sources ?? {})) check(source.path, 'source file')
  for (const asset of pipeline.assets) {
    if (asset.file) check(asset.file, 'asset file')
    const path = asset.parameters.path
    if (asset.type === 'duckdb.seed' && typeof path === 'string' && !/^https?:\/\//i.test(path)) {
      check(resolve(asset.file ? dirname(asset.file) : pipeline.root, path), 'seed file')
    }
  }
  if (options.executorFile) check(options.executorFile, 'executor module')
  const config = options.configFile ?? process.env.BRUIN_CONFIG_FILE
  if (config) check(config, 'configuration file')
  for (let dir = pipeline.root; ; dir = dirname(dir)) {
    const file = ['.bruin.yml', '.bruin.yaml']
      .map((name) => join(dir, name))
      .find((path) => statSync(path, { throwIfNoEntry: false })?.isFile())
    if (file) check(file, 'configuration file')
    if (file || dir === dirname(dir)) break
  }
  for (const name of ['pipeline.yml', 'pipeline.yaml'])
    check(join(pipeline.root, name), 'pipeline definition')
  const macros = join(pipeline.root, 'macros')
  if (lstatSync(macros, { throwIfNoEntry: false })?.isDirectory()) {
    for (const file of readdirSync(macros, { recursive: true, withFileTypes: true })) {
      if (file.isFile() && file.name.endsWith('.sql')) check(join(file.parentPath, file.name), 'SQL macro')
    }
  }
}
