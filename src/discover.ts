import { lstatSync } from 'node:fs'
import { readdir } from 'node:fs/promises'
import { dirname, join, resolve } from 'node:path'

const definitions = ['pipeline.yml', 'pipeline.yaml']
const ignored = new Set(['node_modules', 'dist', '__pycache__', 'coverage'])

/** Preserve file targets, otherwise return the enclosing pipeline or all top-level pipelines below a repository. */
export async function discoverPipelines(path = '.'): Promise<string[]> {
  const root = resolve(path)
  const input = lstatSync(root)
  if (input.isFile()) return [root]
  if (!input.isDirectory()) throw new Error(`Expected a regular file or directory: ${root}`)

  for (let dir = root; ; dir = dirname(dir)) {
    for (const name of definitions) {
      const file = join(dir, name)
      if (lstatSync(file, { throwIfNoEntry: false })?.isFile()) return [file]
    }
    if (dirname(dir) === dir) break
  }

  const pending = [root]
  const found: string[] = []
  while (pending.length) {
    const dir = pending.pop()!
    const entries = await readdir(dir, { withFileTypes: true })
    const definition = definitions.find((name) =>
      entries.some((entry) => entry.name === name && entry.isFile()),
    )
    if (definition) {
      found.push(join(dir, definition))
      continue
    }
    for (const entry of entries) {
      if (entry.isDirectory() && !entry.name.startsWith('.') && !ignored.has(entry.name)) {
        pending.push(join(dir, entry.name))
      }
    }
  }
  if (!found.length) throw new Error(`No pipeline.yml or pipeline.yaml found in ${root}`)
  return found.sort()
}
