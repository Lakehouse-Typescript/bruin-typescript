import { relative, basename, sep } from 'node:path'
import type { Asset, Pipeline } from './types.js'

export interface Selection {
  target?: string
  upstream?: boolean
  downstream?: boolean
  selector?: string
  tags?: string[]
  excludeTags?: string[]
}

export type Edges = Map<string, string[]>

export function reverse(edges: Edges): Edges {
  const result: Edges = new Map(Array.from(edges.keys(), (name) => [name, []]))
  for (const [name, parents] of edges) for (const parent of parents) result.get(parent)?.push(name)
  return result
}

export function expand(names: Iterable<string>, edges: Edges, depth = Infinity): Set<string> {
  const result = new Set(names)
  let layer = [...result]
  for (let i = 0; layer.length && i < depth; i++) {
    const next = []
    for (const name of layer)
      for (const neighbor of edges.get(name) ?? []) {
        if (!result.has(neighbor)) {
          next.push(neighbor)
          result.add(neighbor)
        }
      }
    layer = next
  }
  return result
}

function matches(text: string, pattern: string) {
  const parts = pattern.split('*').map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
  return new RegExp('^' + parts.join('.*') + '$').test(text)
}

function byMethod(pipeline: Pipeline, expression: string): (a: Asset) => boolean {
  const [method, ...rest] = expression.includes(':') ? expression.split(':') : ['fqn', expression]
  const value = rest.join(':').replace(/^\.\//, '')
  if (!value) throw new Error(`Empty selector: ${expression}`)
  switch (method) {
    case 'tag':
      return (asset) => asset.tags.some((tag) => matches(tag, value))
    case 'fqn':
      return (asset) => matches(asset.name, value)
    case 'file':
      return (asset) => !!asset.file && matches(basename(asset.file), value)
    case 'path':
      return (asset) => {
        if (!asset.file) return false
        const path = relative(pipeline.root, asset.file).split(sep).join('/')
        return matches(path, value) || path.startsWith(value.replace(/\/$/, '') + '/')
      }
    default:
      throw new Error(`Unknown selector method: ${method}`)
  }
}

export function select(pipeline: Pipeline, options: Selection, parents: Edges, children: Edges): Set<string> {
  const target = options.target ?? pipeline.target
  if (target !== undefined && !target.trim()) throw new Error('Target asset must be non-empty')
  const tags = options.tags ?? []
  if (options.selector !== undefined && (target || options.upstream || options.downstream || tags.length)) {
    throw new Error('Use selector syntax for tags, assets and graph expansion together')
  }
  if (target && !parents.has(target)) throw new Error(`Unknown target asset: ${target}`)
  function term(text: string) {
    const match = /^(@|(\d*)\+)?([^+@]+?)(\+(\d*))?$/.exec(text)
    if (!match || (match[1] === '@' && match[4])) throw new Error(`Invalid selector: ${text}`)
    const base = pipeline.assets.filter(byMethod(pipeline, match[3])).map((a) => a.name)
    if (match[1] === '@') return expand(expand(base, children), parents)
    const result = match[1] ? expand(base, parents, match[2] ? Number(match[2]) : Infinity) : new Set(base)
    if (match[4])
      for (const name of expand(base, children, match[5] ? Number(match[5]) : Infinity)) result.add(name)
    return result
  }
  let names = new Set<string>()
  if (options.selector !== undefined) {
    for (const group of options.selector.trim().split(/\s+/)) {
      const [first, ...others] = group.split(',').map(term)
      for (const name of first) if (others.every((set) => set.has(name))) names.add(name)
    }
  } else {
    for (const asset of pipeline.assets) {
      if (target && asset.name !== target) continue
      if (tags.length && !tags.some((tag) => asset.tags.includes(tag))) continue
      names.add(asset.name)
    }
    const base = [...names]
    if (options.upstream) names = expand(base, parents)
    if (options.downstream) for (const name of expand(base, children)) names.add(name)
  }
  for (const asset of pipeline.assets) {
    if (options.excludeTags?.some((tag) => asset.tags.includes(tag))) names.delete(asset.name)
  }
  if (!names.size) throw new Error('No assets matched the selection')
  return names
}
